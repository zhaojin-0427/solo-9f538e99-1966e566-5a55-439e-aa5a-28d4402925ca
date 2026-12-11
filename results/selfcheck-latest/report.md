# Solo Archive 自测报告

- 时间(UTC): 2026-12-11T01:44:45Z
- 模式: spawn (`http://127.0.0.1:47301`)
- 结果: **95/95 通过** (PASS)
- 耗时: 10.4s
- Python: 3.11.2 (linux)

## 样本

- 语料: 100000 条; 原始流 15866413 B; 包 15866423 B; 2.9 blob 12582912 B; 熵 7.9998 bit/byte
- corpus sha256: `ac6cb73f51dba8f9088ba3e92bb01619fd8815f47c5ca44ce0f8e54d634f9e6e`
- blob sha256: `7e81bfb5d89830c44013cd921e9d06a31b1b35e812de7076aeaa9965b67f04d1`

## 资源

- 服务 RSS 峰值(VmHWM): 69.25 MiB (限 80 MiB)
- 当前 RSS: 42.33 MiB
- 抹除重写前后体积: 15866423 -> 3283500 B; 共存峰值估计 18.26 MiB (限 24 MiB)
- 关流后 trace 包: 3283500 B (3.13 MiB, 限 5 MiB)

## 逐例结果

| ID | 检查 | 结果 | 说明 |
| --- | --- | --- | --- |
| S00 | 12MiB 2.9 样本为高熵（Shannon>7.99 bit/byte） | ✅ | entropy=7.9998 |
| S01 | server spawned and /api/health OK | ✅ |  |
| S02 | status exposes PID / RSS / 卷占 | ✅ | {"pid": 1118, "rss_mib": 24.3, "rss_peak_mib": 24.3, "storage_bytes": 76, "storage_mib": 0.0, "channels": 0, "records": 0} |
| S03 | status PID matches spawned process | ✅ | status pid=1118 proc pid=1118 |
| S04 | /api/pid returns same PID | ✅ |  |
| S05 | GET / serves API catalog HTML | ✅ |  |
| S06 | api/v1 prefix alias works | ✅ |  |
| R01 | create channel meta | ✅ | status=200 body=b'{"ok":true,"channel":"meta","package_id":"PKG-FC76D3D314DC4CAF","created_at":"2026-12-11T01:44:35Z","pid":1118}' |
| R02 | duplicate channel -> 409 | ✅ | status=409 reason=channel_exists |
| R03 | register int/string/bytes/message + nested child | ✅ | status=200 paths=['1', '2', '3', '4', '4.5'] |
| R04 | schema GET reports canonical types | ✅ | {"1": "int", "2": "string", "3": "bytes", "4": "message", "4.5": "string"} |
| R05 | identical re-registration is idempotent 200 | ✅ | status=200 body=b'{"ok":true,"channel":"meta","added":[],"unchanged":["1","2","3","4"],"paths":["1","2","3","4","4.5"],"schema":[{"number":1,"path":"1","name":"id","type":"int","ty |
| R06 | 改旧号（int->string）-> 409 field_number_conflict | ✅ | status=409 body=b'{"ok":false,"error":{"code":"field_number_conflict","reason":"field_number_conflict","message":"\xe5\xad\x97\xe6\xae\xb5\xe8\xb7\xaf\xe5\xbe\x84 1 \xe5\xb7\xb2\xe |
| R07 | conflict leaves original type intact | ✅ |  |
| R08 | unknown channel schema -> 404 | ✅ |  |
| R09 | erase on unknown channel -> 404 | ✅ |  |
| R10 | filter on unknown channel -> 404 | ✅ |  |
| R11 | bad field number in registration -> 422 | ✅ | b'{"ok":false,"error":{"code":"bad_field_number","reason":"bad_field_number","message":"\xe5\x9d\x8f\xe5\xad\x97\xe6\xae\xb5\xe5\x8f\xb7\xef\xbc\x9a\xe5\xad\x97\xe6\xae\xb5\xe5\x8f |
| R12 | unknown field type -> 422 with reason | ✅ |  |
| R13 | delete channel meta -> 200 | ✅ |  |
| R14 | deleted channel is gone (404) | ✅ |  |
| R15 | deleted channel file removed from volume | ✅ |  |
| T01 | create channel trace | ✅ | status=200 b'{"ok":true,"channel":"trace","package_id":"PKG-92C9D24285724266","created_at":"2026-12-11T01:44:35Z","pid":1118}' |
| T02 | register scalar field 1:int on trace | ✅ |  |
| T03 | import 100k-record corpus with unknowns + 12MiB 2.9 | ✅ | status=200 dt=0.4s body=b'{"ok":true,"channel":"trace","records_imported":100000,"frames":100000,"package_existed":false,"storage_bytes":15866423,"package_id":"PKG-92C9D24285724266 |
| T04 | raw export byte-identical to imported varint stream | ✅ | status=200 len=15866413 expected=15866413 |
| T05 | default package export byte-identical to delivered .arc | ✅ | status=200 len=15866423 arc=15866423 |
| T06 | independent parser counts 100000 frames (old export) | ✅ | frames=100000 |
| T07 | old export contains exact 12MiB high-entropy 2.9 | ✅ | found=12582912 |
| T08 | all 100k unknown field 9999 markers preserved (old) | ✅ | first mismatch at record -1 |
| T09 | channel usage reports package bytes + PID | ✅ | {"ok": true, "channel": "trace", "pid": 1118, "process_rss_bytes": 25071616, "process_rss_peak_bytes": 41385984, "record_count": 100000, "data_dir": "/tmp/solo-check-final/data", " |
| E1-rtraw | import raw stream into empty DB | ✅ | status=200 b'{"ok":true,"channel":"rtraw","records_imported":100000,"frames":100000,"package_existed":false,"storage_bytes":15866423,"package_id":"PKG-55F03860B81F4978","compressed |
| E2-rtraw | empty-DB round-trip identical (raw stream into empty DB) | ✅ | status=200 out=15866413 expected_sha=ac6cb73f51db |
| E3-rtraw | cleanup delete rtraw | ✅ |  |
| E1-rtpkg | import package into empty DB | ✅ | status=200 b'{"ok":true,"channel":"rtpkg","records_imported":100000,"frames":100000,"package_existed":false,"storage_bytes":15866423,"package_id":"PKG-4629B750B0F141F5","compressed |
| E2-rtpkg | empty-DB round-trip identical (package into empty DB) | ✅ | status=200 out=15866423 expected_sha=a5042b2286ab |
| E3-rtpkg | cleanup delete rtpkg | ✅ |  |
| E4 | round-trip channel files reclaimed | ✅ | leftover=[] |
| F01 | filter f1 eq 12345 -> exactly record index 12345 | ✅ | {"ok": true, "channel": "trace", "path": "1", "type": "int", "op": "eq", "value": "12345", "limit": 100, "count": 1, "truncated": false, "matches": [{"index": 12345, "value": 12345 |
| F02 | filter locates special record 77777 | ✅ |  |
| F03 | range filter gt 99990 -> indices 99991..99999 | ✅ | [99991, 99992, 99993, 99994, 99995] |
| F04 | POST JSON filter works | ✅ |  |
| F05 | last-value fixture imported (2 records, duplicate f1) | ✅ |  |
| F06 | duplicate scalar takes LAST value (9 -> record 0) | ✅ | {"ok": true, "channel": "lastv", "path": "1", "type": "int", "op": "eq", "value": "9", "limit": 100, "count": 1, "truncated": false, "matches": [{"index": 0, "value": 9}], "pid": 1 |
| F07 | last-value semantics: value 1 only matches record 1 | ✅ |  |
| F08 | filter by unregistered path -> 404 | ✅ |  |
| F09 | non-integer filter value -> 422 | ✅ |  |
| F10 | bad operator -> 422 | ✅ |  |
| B-bad_magic | bad sample bad_magic -> 422 bad_magic | ✅ | status=422 reason=bad_magic body={"ok":false,"error":{"code":"bad_magic","reason":"bad_magic","message":"魔数校验错：期望 b'SOLOARC1'（8 字节），实际开头为 b'BADMAGIC'","expected_magic":"534f4c4f415 |
| B-truncated_frame_length | bad sample truncated_frame_length -> 422 truncated | ✅ | status=422 reason=truncated body={"ok":false,"error":{"code":"truncated","reason":"truncated","message":"截断：第 0 条记录声明长度 100 字节，但流中只剩 2 字节（越出流末尾）","record_index":0,"offset":0,"decla |
| B-truncated_varint_prefix | bad sample truncated_varint_prefix -> 422 truncated | ✅ | status=422 reason=truncated body={"ok":false,"error":{"code":"truncated","reason":"truncated","message":"截断：varint 长度前缀在读取完成前结束","offset":1},"reason":"truncated","code":"truncated" |
| B-trailing_bytes | bad sample trailing_bytes -> 422 trailing_bytes | ✅ | status=422 reason=trailing_bytes body={"ok":false,"error":{"code":"trailing_bytes","reason":"trailing_bytes","message":"余尾：声明区域结束后仍有 5 个多余字节（开头 deadbeef00）","trailing_bytes":5,"tra |
| B-decompression_limit | bad sample decompression_limit -> 422 decompression_limit | ✅ | status=422 reason=decompression_limit body={"ok":false,"error":{"code":"decompression_limit","reason":"decompression_limit","message":"解压超限：解压后数据超过上限 16777216 字节（约 16 MiB），已拒绝该流"," |
| B-varint_overflow_frame | bad sample varint_overflow_frame -> 422 varint_overflow | ✅ | status=422 reason=varint_overflow body={"ok":false,"error":{"code":"varint_overflow","reason":"varint_overflow","message":"超 64 位 varint：第 10 字节仍带续位（需要第 11 字节）","offset":9},"reason |
| B-varint_overflow_tag | bad sample varint_overflow_tag -> 422 varint_overflow | ✅ | status=422 reason=varint_overflow body={"ok":false,"error":{"code":"varint_overflow","reason":"varint_overflow","message":"超 64 位 varint：第 10 字节仍带续位（需要第 11 字节）","offset":10},"reaso |
| B-bad_field_number_zero | bad sample bad_field_number_zero -> 422 bad_field_number | ✅ | status=422 reason=bad_field_number body={"ok":false,"error":{"code":"bad_field_number","reason":"bad_field_number","message":"坏字段号：字段号 0 不在 1..536870911 范围内","offset":1,"record_ind |
| B-bad_field_number_too_large | bad sample bad_field_number_too_large -> 422 bad_field_number | ✅ | status=422 reason=bad_field_number body={"ok":false,"error":{"code":"bad_field_number","reason":"bad_field_number","message":"坏字段号：字段号 536870912 不在 1..536870911 范围内","offset":1,"re |
| B-bad_wire_type_group3 | bad sample bad_wire_type_group3 -> 422 bad_wire_type | ✅ | status=422 reason=bad_wire_type body={"ok":false,"error":{"code":"bad_wire_type","reason":"bad_wire_type","message":"非法线型：字段 1 的 wire type=3，只允许 0(varint)/1(fixed64)/2(length-delim |
| B-bad_wire_type_6 | bad sample bad_wire_type_6 -> 422 bad_wire_type | ✅ | status=422 reason=bad_wire_type body={"ok":false,"error":{"code":"bad_wire_type","reason":"bad_wire_type","message":"非法线型：字段 1 的 wire type=6，只允许 0(varint)/1(fixed64)/2(length-delim |
| B-wire_type_mismatch_int | bad sample wire_type_mismatch_int -> 422 wire_type_mismatch | ✅ | status=422 reason=wire_type_mismatch body={"ok":false,"error":{"code":"wire_type_mismatch","reason":"wire_type_mismatch","message":"线型失配：已登记整型字段 1 应为 wire=0 varint，实际收到 wire=2 leng |
| B-out_of_parent_bounds | bad sample out_of_parent_bounds -> 422 out_of_parent_bounds | ✅ | status=422 reason=out_of_parent_bounds body={"ok":false,"error":{"code":"out_of_parent_bounds","reason":"out_of_parent_bounds","message":"越父界：字段 1 声明长度 50 超出其父消息边界（父消息结束于 5，字段结束于 5 |
| B-depth_exceeded_17 | bad sample depth_exceeded_17 -> 422 depth_exceeded | ✅ | status=422 reason=depth_exceeded body={"ok":false,"error":{"code":"depth_exceeded","reason":"depth_exceeded","message":"嵌套超过 16 层：沿已登记子消息路径到达第 17 层","offset":35,"record_index":0,"p |
| B-bad_utf8 | bad sample bad_utf8 -> 422 bad_utf8 | ✅ | status=422 reason=bad_utf8 body={"ok":false,"error":{"code":"bad_utf8","reason":"bad_utf8","message":"坏 UTF-8：已登记字符串字段 3 的字节不是合法 UTF-8","offset":3,"record_index":0,"path":"3","leng |
| B-depth16 | 16 nesting levels accepted | ✅ | status=200 b'{"ok":true,"channel":"badlab","records_imported":1,"frames":1,"package_existed":false,"storage_bytes":46,"package_id":"PKG-CF421BDCFD0A4395","compressed_input":false," |
| B-param-json | malformed JSON body -> 422 | ✅ | status=422 b'{"ok":false,"error":{"code":"bad_params","reason":"bad_params","message":"\xe5\x9d\x8f\xe5\x8f\x82\xef\xbc\x9aJSON \xe8\xa7\xa3\xe6\x9e\x90\xe5\xa4\xb1\xe8\xb4\xa5\xef |
| B-param-path | non-numeric dotted path -> 422 | ✅ |  |
| B-param-empty | erase without path -> 422 | ✅ |  |
| B-unknown-path | erase unregistered 2.9 -> 404 | ✅ | status=404 b'{"ok":false,"error":{"code":"not_found","reason":"not_found","message":"\xe6\x9c\xaa\xe7\x9f\xa5\xe5\xb7\xb2\xe7\x99\xbb\xe8\xae\xb0\xe7\x82\xb9\xe5\x8f\xb7\xe8\xb7\xa |
| B-pid-unchanged | server PID unchanged after all 422s | ✅ | before=1118 after=1118 |
| B-data-unchanged | trace export hash + count unchanged after bad samples | ✅ | sha same=True count=100000 |
| B-file-unchanged | trace archive file bytes unchanged | ✅ | before=15866423 after=15866423 |
| SUS0 | suspended export started with full package length | ✅ | status=200 cl=15866423 first=65536 |
| SUS1 | 补登 field 2 as message while export suspended | ✅ | status=200 b'{"ok":true,"channel":"trace","added":["2"],"unchanged":[],"paths":["1","2"],"schema":[{"number":1,"path":"1","name":"id","type":"int","type_cn":"\xe6\x95\xb4\xe5\x9e\x |
| SUS2 | 补登 dotted path 2.9 as bytes while export suspended | ✅ | status=200 b'{"ok":true,"channel":"trace","added":["2.9"],"unchanged":[],"paths":["1","2","2.9"],"schema":[{"number":1,"path":"1","name":"id","type":"int","type_cn":"\xe6\x95\xb4\x |
| SUS3 | persistent erase 2.9 -> 200, scanned 100k changed 1 | ✅ | status=200 dt=0.8s info={"channel": "trace", "path": "2.9", "records_scanned": 100000, "records_changed": 1, "bytes_before": 15866423, "bytes_after": 3283500, "coexist_peak_estimat |
| SUS4 | post-erase package <= 5 MiB | ✅ | bytes_after=3283500 (3.13 MiB) |
| SUS5 | rewrite coexistence peak estimate <= 24 MiB | ✅ | estimate=19149923 (18.26 MiB) |
| SUS6 | original suspended stream drained to declared length | ✅ | got=15866423 cl=15866423 |
| SUS7 | 原流读完旧版：drained stream is the pre-erase corpus (含 2.9) | ✅ | magic=b'SOLOARC1' region_sha=ac6cb73f51db corpus_sha=ac6cb73f51db |
| SUS8 | old version stream still carries exact 2.9 blob | ✅ | frames=100000 blob=12582912 |
| SUS9 | old version keeps every unknown field | ✅ |  |
| SUS10 | 新导无 2.9、留未知项（100k 帧全量校验） | ✅ | status=200 frames=100000 blob_bytes_present=False path2.9=False unknown_bad_i=-1 len=3283490 |
| SUS11 | new raw export within 5 MiB | ✅ | len=3283490 (3.13 MiB) |
| SUS12 | new package export wraps the new raw stream | ✅ |  |
| SUS13 | usage reflects shrunk package | ✅ | {"ok": true, "channel": "trace", "pid": 1118, "process_rss_bytes": 44388352, "process_rss_peak_bytes": 72609792, "record_count": 100000, "data_dir": "/tmp/solo-check-final/data", " |
| RES01 | server RSS peak <= 80 MiB (VmHWM) | ✅ | rss_peak=69.2 MiB now=42.3 MiB sampled_peak=54.0 |
| RES02 | server RSS current <= 80 MiB | ✅ | rss_now=42.3 MiB |
| RES03 | scenario volume phase peak <= 24 MiB (sampled trace footprint) | ✅ | phase_peak_trace=18.26 MiB phase_peak_total=18.27 |
| RES04 | trace volume after stream close <= 5 MiB | ✅ | trace.arc=3283500 (3.13 MiB) |
| RES05 | whole private data dir at rest reasonably small (<= 8 MiB) | ✅ | data_dir=3.14 MiB |
| RST0 | server restarted and healthy | ✅ | old_pid=1118 new_pid=1203 |
| RST1 | PID changed on restart (new process) | ✅ | 1118 -> 1203 |
| RST2 | schema + 100k records persisted across restart | ✅ | status=200 count=100000 paths=['1', '2', '2.9'] |
| RST3 | erasure + unknown fields survive restart | ✅ | frames=100000 blob_absent=True path_gone=True unknown=True len=3283490 |
| RST4 | filter works after restart | ✅ | {"ok": true, "channel": "trace", "path": "1", "type": "int", "op": "eq", "value": "77777", "limit": 100, "count": 1, "truncated": false, "matches": [{"index": 77777, "value": 77777 |
