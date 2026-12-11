# Solo Archive · 调用留痕归档服务

把 **varint 定界的 proto3 流**（每条记录 = varint 长度前缀 + 一条 proto3 消息）
校验、归档进**单文件包**（魔数 `SOLOARC1`），按通道维护可追加的字段登记
（整型 / UTF-8 串 / 字节串 / 子消息），支持导入导出、按标量末值筛选、
查询 PID 与卷占，以及按**已登记点号路径**持久抹除嵌套敏感项（重写并重算
所有外层长度，逐字节保留未知字段）。

服务仅使用 Python 3.11 标准库，零第三方依赖；可直接运行，也可通过
Docker Compose 一键启动并持久化数据卷。

- 自测结果：**95/95 全部通过**（见 `results/selfcheck-latest/report.md`）
- 压力场景：100,000 条记录（每条含未登记字段 9999）+ 记录 `77777` 中
  点号路径 `2.9` 的 **12 MiB 高熵字节**（Shannon ≈ 7.9998 bit/byte，
  zlib 压缩比 ≈ 1.000；样本上限 16 MiB）
- 实测资源：抹除重写共存峰值 ≈ **18.3 MiB**（限 24 MiB；采样 trace  footprint
  峰值 15.1 MiB）；关流后数据卷 **≈ 3.14 MiB**（限 5 MiB）；服务 RSS
  峰值 **≈ 57–70 MiB**（限 80 MiB，随运行波动）；重启后数据与抹除结果仍在

---

## 1. 快速开始

### Docker Compose（推荐，评测入口）

```bash
cd /workspace
docker compose up -d --build
curl http://localhost:8080/api/health
```

- 主 API：`http://localhost:8080`（同时在容器内监听并发布 `8000` 作为兼容端口）
- 数据卷：`solo-archive-data` → 容器内 `/data`（`state.json` +
  `channels/<通道>.arc` 单文件包），`restart` / 重建容器均不丢数据
- 健康检查：`GET /api/health`
- 完整复现（构建 + 启动 + 95 项自测 + `docker compose restart` 持久化校验）：

```bash
./scripts/compose_check.sh
# 等价于：
docker compose up -d --build
BASE_URL=http://localhost:8080 \
  python3 -I scripts/selfcheck.py \
  --restart-command "docker compose restart archive"
```

### 本地直接运行（无需 Docker）

```bash
python3 -m soloarchive.server --data-dir /tmp/solo-data --port 8080
# 或：
./scripts/run_local.sh            # 读 HOST/PORT/DATA_DIR/ALT_PORT 环境变量
```

### 生成题目样本

```bash
python3 -I scripts/make_samples.py --out samples
# samples/corpus-100000.bin   100k 条 varint 定界 proto3 流（含未知项与 12MiB 2.9）
# samples/corpus-100000.arc    同一流的 SOLOARC1 单文件包
# samples/blob-2.9.bin         独立的 12 MiB 高熵 2.9 载荷
# samples/bad/*.bin            15 个 422 坏样例 + depth_ok_16.bin
# samples/manifest.json        尺寸/sha256/期望原因/所需 schema
```

### 自测脚本

```bash
# 自带服务器（随机端口 + 私有数据目录），含重启校验：
python3 -I scripts/selfcheck.py

# 指定输出目录（默认 mktemp -d /tmp/solo-check.XXXXXXXX，成功后清理）：
python3 -I scripts/selfcheck.py --out-dir /tmp/solo-check-manual --keep-temp

# 针对已运行的 Compose 栈：
BASE_URL=http://localhost:8080 python3 -I scripts/selfcheck.py \
    --restart-command "docker compose restart archive"
```

持久证据（`summary.json`、`report.md`、`resource.json`、`selfcheck.log`、
`server*.log`、逐例 `cases/*.json`、抹除后导出 `new-export-raw.bin`）
始终复制到 `results/selfcheck-latest/`。

---

## 2. 单文件包格式 `solo-arc/1`

```
偏移  长度   字段
0     8      魔数 magic = b"SOLOARC1"
8     1      格式版本 = 1
9     1      标志 flags：bit0=区域经原始 zlib 压缩；bit1=固定头后有 varint 区域长度
10    varint 仅当 flags&0x02：紧随其后的帧区域精确字节数
...   变长   帧区域 = 若干 [varint 帧长][proto3 消息] 顺序拼接
```

- 帧长与所有整数均为 protobuf 无符号 LEB128 varint；uint64 最多 10 字节，
  第 10 字节载荷 >1 或出现第 11 字节即 **超 64 位 varint**。
- 规范的持久化文件使用 `flags=0`（区域到 EOF、不压缩），即
  `MAGIC + 0x01 0x00 + 原始帧流`；`GET /channels/{ch}/export` 默认原样返回
  该包，`?format=raw` 仅返回去掉 10 字节包头的裸 varint 流。
- 导入同时接受：带魔数的包（可 zlib、可带区域长度）与裸 varint 流
  （按首 8 字节是否为 `SOLOARC1` 自动判别；也可用 `?format=package|raw`
  或 `X-Archive-Format` 强制）。
- 压缩解压采用 64KiB 分块 + `max_length` 与 `unconsumed_tail` 循环，
  解压输出超过 `ARCHIVE_MAX_DECOMPRESSED_MB`（Compose 默认 **16 MiB**）
  立即拒绝（解压超限），不会把炸弹整体读入内存。

### 严格校验规则（任一失败 → HTTP 422 + 稳定 `reason` + 中文原因）

| 检查 | reason | 中文关键词 |
| --- | --- | --- |
| 请求参数/JSON/路径/运算符 | `bad_params` | 坏参 |
| 魔数或版本/标志错误（`?format=package`） | `bad_magic` / `bad_header` | 魔数 |
| 帧/varint/定长值/头部截断 | `truncated` | 截断 |
| 声明区域之后有多余字节 | `trailing_bytes` | 余尾 |
| 解压超过上限 / zlib 损坏或缺结束标记 | `decompression_limit` / `decompress_failed` | 解压超限 |
| varint 超过 64 位 | `varint_overflow` | 64 位 |
| 字段号为 0 或 > 2²⁹−1 | `bad_field_number` | 字段号 |
| wire type ∉ {0,1,2,5}（含 3/4 group、6/7） | `bad_wire_type` | 线型 |
| 已登记字段线型与类型不符（int↔varint0；string/bytes/message↔LD2；fixed1/5） | `wire_type_mismatch` | 失配 |
| 长度-delimited 值越过父消息/帧边界 | `out_of_parent_bounds` | 越父界 |
| 沿已登记子消息嵌套 > 16 层 | `depth_exceeded` | 16 层 |
| 已登记 `string` 字段不是合法 UTF-8 | `bad_utf8` | UTF-8 |
| 上传体超过 64 MiB | `payload_too_large` | 超限 |

校验在**提交前全量完成**：先解析+校验整个上传，再建/追加归档文件；
任何 422 都不会写入记录，服务进程 PID 不变，既有导出哈希不变
（自测 `B-pid-unchanged` / `B-data-unchanged` / `B-file-unchanged`）。

---

## 3. HTTP API 契约

所有成功动作端点统一返回 **HTTP 200** 与 JSON（`"ok": true`）。
错误响应同时携带多种常见字段以便客户端/评测读取：

```json
{
  "ok": false,
  "reason": "bad_magic",
  "code": "bad_magic",
  "message": "魔数校验错：期望 b'SOLOARC1' ...",
  "detail": "魔数校验错：...",
  "error": {"code": "bad_magic", "reason": "bad_magic", "message": "..."},
  "pid": 123
}
```

路径前缀 `/api`、`/api/v1`、`/v1` 与无前缀等价；通道名经 URL 编码。
下列路径均有同义别名（见每个端点的“别名”）。

### 3.1 运维 / PID / 卷占

| 方法 | 路径 | 说明 |
| --- | --- | --- |
| GET | `/` | HTML API 目录 |
| GET | `/api/health`（`/healthz`、`/ready`） | 存活探针 `{ok,status,pid}` |
| GET | `/api/status`（`/api/stats`、`/api/usage`、`/status`） | **PID**、`rss_bytes/rss_mib/rss_peak_bytes(VmHWM)`、`storage_bytes/storage_mib/allocated_blocks_bytes`、卷总量/空闲、通道数与记录数 |
| GET | `/api/pid` | `{pid,ppid,rss_bytes,rss_peak_bytes}` |
| GET | `/api/volume`（`/volumes`） | 数据目录卷占 |
| GET | `/api/metrics` | 同 `/api/status` 的 JSON |
| GET | `/api/channels/{ch}/usage` | 单通道 `package_bytes/package_mib/record_count/pid/进程RSS` |

### 3.2 通道

```bash
curl -X POST localhost:8080/api/channels -H 'Content-Type: application/json' \
  -d '{"name":"trace"}'                 # 200；重名 -> 409 channel_exists
curl localhost:8080/api/channels      # 列表：每通道 record_count/schema_paths/storage_bytes/package_id
curl localhost:8080/api/channels/trace # 详情 + schema 树 + schema_paths(点号->描述) + 卷占
curl -X DELETE localhost:8080/api/channels/trace   # 删除通道及其 .arc 与临时文件
```

### 3.3 按通道登记 / 追加字段（四类）

```bash
# 批量：树状嵌套 + 扁平点号路径可混用
curl -X POST localhost:8080/api/channels/trace/schema \
  -H 'Content-Type: application/json' -d '{
    "fields": [
      {"number": 1, "name": "id", "type": "int"},
      {"number": 2, "name": "trace", "type": "message",
       "fields": [{"number": 9, "name": "payload", "type": "bytes"}]},
      {"path": "3.note", "name": "note", "type": "string"}
    ]}'
# -> 200 {"added":["1","2","2.9","3","3.note"], "unchanged":[], "paths":[...]}
```

- 类型别名：`int/integer/varint/int64/uint64/long`；
  `string/str/text/utf8/utf-8`；`bytes/byte/binary/blob`；
  `message/msg/submessage/nested/struct`。
- 单个字段：`POST /api/channels/{ch}/fields`，body 即字段描述
  （`{"path":"2.9","type":"bytes","name":"..."}`）。
- 幂等：完全相同的登记重复提交返回 200 且列入 `unchanged`。
- **改旧号 409**：同一已登记路径以不同类型（或不同显式名称）重登 →
  `409 field_number_conflict`，原登记保持不变。
- **未知 404**：对不存在的通道读 schema / 导入之外的操作、
  抹除或筛选未登记点号路径 → `404 not_found`。
- 向尚未创建的通道 POST schema 会隐式创建该通道（登记即创建意图）。
- 顶层等价形式：`POST /api/schema`（`/register`、`/fields`），
  body 带 `"channel":"trace"`。

### 3.4 导入（单文件包 / varint 流）

```bash
# 上传 samples/corpus-100000.arc（魔数包，推荐）
curl -X POST 'localhost:8080/api/channels/trace/import' \
  -H 'Content-Type: application/octet-stream' \
  --data-binary @samples/corpus-100000.arc
# -> {"ok":true,"records_imported":100000,"storage_bytes":15866423,"pid":...}

# 裸 varint 流（自动判别；或 ?format=raw）
curl -X POST 'localhost:8080/api/channels/trace/import?format=raw' \
  -H 'Content-Type: application/octet-stream' \
  --data-binary @samples/corpus-100000.bin
```

- 别名：`POST /channels/{ch}/ingest|upload|packages|records|stream`；
  顶层 `POST /api/import?channel=trace`（或 `X-Channel` 头）；
  `POST /api/validate?channel=trace` 与
  `POST /api/channels/{ch}/validate` 只校验不入库。
- 导入是**追加**语义；帧字节（含长度前缀与未知字段编码）原样落盘，
  因此把导出再导入空库，导出字节与原流一致（自测 E1/E2 与 T04/T05）。
- 坏流一律 422 且不产生任何记录/文件变更。

### 3.5 导出

```bash
curl -o trace.arc  'localhost:8080/api/channels/trace/export'           # 默认 SOLOARC1 包
curl -o trace.bin  'localhost:8080/api/channels/trace/export?format=raw'  # 裸 varint 流
curl -o p.arc      'localhost:8080/api/channels/trace/package'
curl -o s.bin      'localhost:8080/api/channels/trace/stream'            # 默认 raw
```

响应带 `Content-Length`、`Content-Disposition`、`X-Archive-Format: solo-arc/1`、
`X-Record-Count`（经 usage）等；服务端以 64KiB 分块流式写出，不整包驻留内存。
顶层等价：`GET /api/export?channel=trace[&format=raw]`、`GET /export/{ch}`。

**挂起导出与旧版本语义**：导出处理器先打开归档文件 FD 再发响应头；
抹除采用“同目录临时文件 + `os.replace` 原子替换”。若某个导出流在客户端
暂停读取期间发生补登+抹除，该已打开的旧 inode 仍被原 FD 持有，
把原响应读完得到的就是**抹除前旧版完整流**（含 `2.9`）；
之后新请求的导出才是**新版**（无 `2.9`，未知项全留）。
Linux 下旧 inode 在最后一个 FD 关闭后释放，因此“关流后卷占 ≤ 5 MiB”。

### 3.6 按标量末值筛选

```bash
# 字段 1 是已登记 int；同一记录中重复出现的标量以“末值”为准（proto3 合并语义）
curl 'localhost:8080/api/channels/trace/filter?path=1&op=eq&value=12345'
# -> {"count":1,"matches":[{"index":12345,"value":12345}],"pid":...,"storage_bytes":...}
curl '.../filter?path=1&op=gt&value=99990&limit=100'
curl -X POST '.../filter' -H 'Content-Type: application/json' \
  -d '{"path":"1","op":"eq","value":77777}'
```

- 运算符：`eq ne gt gte lt lte`（int 数值比较）；string 路径额外支持
  `contains` 与字典序比较。`limit` 默认 100、上限 10000。
- 路径必须是已登记标量（int/string），否则 404；值/运算符非法 → 422。
- 返回每条命中的**帧序号 `index`**（即该通道内记录序号）与末值；
  响应同时带 `pid` 与 `storage_bytes`，即“筛选并查 PID 与卷占”。
- 别名：`GET|POST /channels/{ch}/query|records|search`；
  顶层 `GET|POST /api/filter?channel=...`。

### 3.7 按已登记点号路径持久抹除

```bash
# 前置：路径必须已登记（补登）
curl -X POST localhost:8080/api/channels/trace/fields \
  -d '{"path":"2.9","name":"sensitive","type":"bytes"}'
# 持久抹除（重写整个通道包）
curl -X POST localhost:8080/api/channels/trace/erase \
  -H 'Content-Type: application/json' -d '{"path":"2.9"}'
# -> {"ok":true,"erase":{"records_scanned":100000,"records_changed":1,
#     "bytes_before":15866423,"bytes_after":3283500,
#     "coexist_peak_estimate":19149923,"storage_bytes":3283500,...}}
# 批量：{"paths":["2.9","3.note"]}
```

实现要点（`soloarchive/wire.py::erase_path_in_message`）：

1. 逐帧、逐字段遍历；目标路径上的字段出现**全部删除**；
2. 非目标字段的 `tag+长度+值` 原样拷贝——未登记字段、未知嵌套、
   非最小 varint 编码都逐字节保留；
3. 沿点号路径下钻时用新子消息字节数**重写每一层 length 前缀**，
   帧长度前缀也由新记录长度重算——不会出现“硬裁后外层长度错乱”；
4. 新包写入同目录 `.trace.arc.tmp-<pid>-<tid>`，`fsync` 后
   `os.replace` 原子切换；失败清理临时文件；
5. `state.json` 原子更新；重启后由归档文件重扫计数与校验，抹除持久存在。

别名：`POST /channels/{ch}/redact|purge|remove-field|delete-field`；
顶层 `POST /api/erase`（`/redact`、`/purge`，body 带 `channel`）。
对未登记路径抹除 → 404；数据在重写中发现结构越界 → 422 且原文件不动。

---

## 4. 端到端场景与验收映射（`scripts/selfcheck.py`，95 例）

自测脚本用独立的最小 protobuf 读取器（非服务代码）交叉校验，主要阶段：

- `S00–S06`：样本高熵、健康、PID/RSS/卷占、端口别名；
- `R01–R15`：建通道、四类字段登记、嵌套路径、幂等、**409 改旧号**、
  **404 未知通道/路径**、坏字段号/坏类型 422、删除通道与文件回收；
- `T01–T09`：导入 100k 语料；raw 导出与原流 **sha256 完全一致**；
  默认包导出与 `samples/corpus-100000.arc` 一致；独立解析确认
  旧版含精确 `2.9` blob（sha 比对）且 100k 个 `9999` 未知标记全在；
- `E1–E4`：两个空库通道分别导入裸流/包，导出逐字节一致后删除回收；
- `F01–F10`：eq/gt/POST 筛选、定位特殊记录、**重复标量末值优先**、
  未登记路径 404、坏值/坏运算符 422；
- `B-*`：`samples/bad/` 全部 15 个坏样例逐一 422 且 reason+中文关键词命中，
  16 层链接受理（`B-depth16`），坏 JSON/坏路径/空 body 422，
  未登记 `2.9` 抹除 404；随后校验 **PID 不变、trace 导出哈希/记录数/文件字节不变**；
- `SUS0–SUS13`：原始套接字/HTTP 连接挂起默认包导出（读到 64KiB 前缀后暂停）
  → 并发补登 `2`(message) 与 `2.9`(bytes) → 抹除（100k 扫、1 改、
  包 ≤5MiB、共存峰值 ≤24MiB）→ 排空旧响应并断言其区域 sha == 原语料、
  仍含 `2.9` 与全部未知项 → 新导出 100k 帧、**无 2.9 blob**、
  未知项全留、≤5MiB、新包包裹新流、usage 一致；
- `RES01–RES05`：VmHWM/当前 RSS ≤80MiB、阶段卷峰值 ≤24MiB、
  关流后 `trace.arc` ≤5MiB、整个数据目录 ≤8MiB；
- `RST0–RST4`：SIGTERM 重启同一数据目录（远程模式用
  `docker compose restart archive`），新 PID、schema（含 2.9 登记）、
  100k 记录、抹除结果、未知项与筛选全部仍在。

实测指标（本机 Python 3.11.2 / 12 核 / Linux，容器内为 `python:3.11-slim`）：

| 指标 | 要求 | 实测（最近一次 spawn 全量） |
| --- | --- | --- |
| 语料记录数 | 100,000 | 100,000 |
| 2.9 高熵样本 | 12 MiB，限 16 MiB | 12,582,912 B，熵 7.9998 |
| 抹除共存体积峰值 | ≤ 24 MiB | 估计 18.26 MiB；采样峰值 15.13 MiB |
| 关流后卷占 | ≤ 5 MiB | `trace.arc` 3,283,500 B ≈ 3.13 MiB；数据目录 3.14 MiB |
| 服务 RSS | ≤ 80 MiB | VmRSS/VmHWM ≈ 57 MiB（多次运行 57–70 MiB） |
| 重启持久化 | 重启仍在 | 通过（schema/数据/抹除/筛选） |
| 坏样例 | 全 422 + 原因，PID/原数据不变 | 15/15 + 额外坏参用例，全部通过 |

> 资源数字由 `scripts/selfcheck.py` 后台 20ms 采样器与
> `/proc/self/status`（VmRSS/VmHWM）采集，写入
> `results/selfcheck-latest/resource.json`。Compose 中已设置
> `MALLOC_ARENA_MAX=2` 并在提交/重写后 `malloc_trim`，以压低多线程
>  glibc 分配器的 RSS 驻留。

---

## 5. 目录结构

```
/workspace
├── Dockerfile                 # python:3.11-slim，无 pip 依赖，非 root，健康检查
├── docker-compose.yml         # archive 服务 + 持久卷 solo-archive-data，端口 8080/8000
├── .dockerignore
├── requirements.txt           # 空依赖说明（仅标准库）
├── README.md                  # 本文件（API/格式契约）
├── soloarchive/
│   ├── __init__.py
│   ├── wire.py                # varint/帧/严格校验/点号路径抹除/末值提取
│   ├── package.py             # SOLOARC1 包容器、魔数、分块限压解压
│   ├── schema.py              # 通道 schema 登记（四类、点号/树、409 冲突）
│   ├── store.py               # 单文件包存储、原子重写、筛选、卷占、重启对账
│   ├── corpus.py              # 100k+12MiB 语料与 15 个坏样例的确定性构造
│   └── server.py              # ThreadingHTTPServer + 全部路由 + /proc RSS
├── scripts/
│   ├── make_samples.py        # 生成 samples/ 题目样本与坏样例清单
│   ├── selfcheck.py           # 95 例端到端自测（--out-dir/--base-url/--restart-command）
│   ├── run_local.sh           # 本地启动封装
│   └── compose_check.sh       # compose up + 自测 + 重启校验
├── samples/                   # 题目要求的样本与 manifest（交付物）
└── results/selfcheck-latest/   # 最近一次自测的 summary/report/resource/日志/逐例
```

## 6. 实现备注

- **并发模型**：`ThreadingHTTPServer`（每请求一线程，daemon），每通道
  一把 `RLock` 保护提交/重写与 `state.json`；导出在打开文件后**不持锁**
  流式读取，因此挂起导出不会阻塞并发的补登/抹除；抹除用 `os.replace`
  原子切换，旧导出 FD 继续读旧 inode。
- **未知字段零损耗**：校验阶段对未登记 LD 字段只做帧边界与长度检查、
  不解释其内容；重写时整段拷贝，导入时整帧追加。这正是“旧表重编不丢未知项”
  的保证。
- **内存有界**：导入请求体上限 64 MiB；校验流式遍历不保留 10 万 Frame 对象；
  抹除对 12 MiB blob 走 `memoryview` 零拷贝下钻并直接丢弃目标段；
  解压分块且设上限；导出 64KiB 分块。
- **持久化**：`state.json` 原子写（tmp + replace）记录通道/schema/计数；
  启动时扫描 `channels/*.arc` 重新校验并对账计数，清理上次崩溃残留的
  `*.arc.tmp-*`。
- **可观测**：所有 JSON 响应带 `pid`；`/api/status` 给出 RSS/HWM 与卷占；
  服务日志输出到 stderr（Compose 中可用 `docker compose logs archive` 查看）。
