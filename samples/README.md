# 样本与坏样例（由 `scripts/make_samples.py` 确定性生成）

重新生成：

```bash
python3 -I ../scripts/make_samples.py --out .
```

## 压力语料

| 文件 | 大小 | 说明 |
| --- | --- | --- |
| `corpus-100000.bin` | 15,866,413 B（≈15.13 MiB） | 100,000 条 varint 定界 proto3 帧；每条含字段 `1`=记录 id 与**未登记**字段 `9999`（24 B 确定性标记）；第 `77777` 条额外含点号路径 `2`(message)→`9`(bytes) = 12 MiB 高熵载荷 |
| `corpus-100000.arc` | 15,866,423 B | 同一帧流外加 10 B `SOLOARC1` 头（版本 1，flags=0）的单文件包 |
| `blob-2.9.bin` | 12,582,912 B（12 MiB） | 独立的 `2.9` 高熵载荷（SplitMix64 确定性流，Shannon ≈ 7.9998 bit/byte，前 4 MiB zlib 压缩比 ≈ 1.000）；样本上限 16 MiB |
| `manifest.json` | — | 全部产物的字节数、sha256、坏样例期望状态/原因/关键词/通道/格式/schema |

每条记录的未知标记可独立复算：`U` + 8 位十进制下标 + 15 B SplitMix 派生字节
（见 `soloarchive/corpus.py::unknown_payload`）。

## 坏样例 `bad/`（上传到归档 API 必须返回 422 且带原因）

| 文件 | 期望 reason | 命中关键词 | 通道 / 格式 |
| --- | --- | --- | --- |
| `bad_magic.bin` | `bad_magic` | 魔数 | trace / `?format=package` |
| `truncated_frame_length.bin` | `truncated` | 截断 | trace / auto（帧长越界） |
| `truncated_varint_prefix.bin` | `truncated` | 截断 | trace / auto（varint 未结束） |
| `trailing_bytes.bin` | `trailing_bytes` | 余尾 | trace / package（区域长度后多 5 B） |
| `decompression_limit.bin` | `decompression_limit` | 解压超限 | trace / package（128 MiB 零压缩炸弹，服务端上限 16 MiB） |
| `varint_overflow_frame.bin` | `varint_overflow` | 64 位 | trace / auto（11 字节帧长 varint） |
| `varint_overflow_tag.bin` | `varint_overflow` | 64 位 | trace / auto（标签 varint 超 64 位） |
| `bad_field_number_zero.bin` | `bad_field_number` | 字段号 | trace |
| `bad_field_number_too_large.bin` | `bad_field_number` | 字段号 | trace（字段号 2²⁹） |
| `bad_wire_type_group3.bin` | `bad_wire_type` | 线型 | trace（wire=3 group） |
| `bad_wire_type_6.bin` | `bad_wire_type` | 线型 | trace（wire=6） |
| `wire_type_mismatch_int.bin` | `wire_type_mismatch` | 失配 | trace（已登记 `1:int`，却以 wire=2 发送） |
| `out_of_parent_bounds.bin` | `out_of_parent_bounds` | 父界 | trace（LD 长度 50 实际 2 B） |
| `depth_exceeded_17.bin` | `depth_exceeded` | 16 层 | badlab（先登记 17 层 `1` 子消息树 + 叶 `9:bytes`） |
| `bad_utf8.bin` | `bad_utf8` | UTF-8 | badlab（先登记 `3:string`，载荷 `ff fe`） |
| `depth_ok_16.bin` | **200** | — | badlab（恰好 16 层，必须受理） |

这些文件由 `scripts/selfcheck.py` 逐例上传并断言状态码、`reason`/中文关键词，
同时验证全部坏请求后服务 PID、trace 导出 sha256 与记录数均不变。
