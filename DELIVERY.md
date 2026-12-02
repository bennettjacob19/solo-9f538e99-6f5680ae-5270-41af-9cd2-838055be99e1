# 交付报告：PTPv2 双步透明时钟演练台（两路驻留时间核对）

- 日期：2026-12-02
- 工作目录：`/workspace`（git 分支 `main`，初始提交 `8510c33` 为空树提交，本次全部为新增文件，未改动任何既有文件）
- 结论：**功能已做成并全部实测通过**——16 个自动化测试通过；端到端场景核验 **35/35 断言通过（连续 3 轮）**；Compose 编排通过 `docker compose config` 校验。本沙箱无 Docker daemon，容器实际启动需在目标环境执行（见第 5 节"环境限制与待补项"）。

---

# 第二轮交付（2026-12-02）：UDP 重传去重、配对状态与两路队列修复

本轮任务：**PTP 透明时钟收到 UDP 重传时，同一序号的 Sync/Follow_Up 可能重复进入；修复配对状态和两路队列**，并在 `/docs` 演示重复帧、暂缓恢复、超时查询。完整演示手册见新增的 **[`docs/duplicate-retransmission-demo.md`](docs/duplicate-retransmission-demo.md)**。

## R1. 根因（修复前实测复现）

旧 `_handle_message` 对每个到达帧无条件覆盖 `sync/follow_ingress_perf_ns`、`sync/follow_summary`、`follow_msg`，并在每次 Sync 到达时向两路队列各 `put` 一个 Sync、在 Follow 配对分支重复入队；配对/等待分支用 `rec.status != "paired"` 判断，导致：

1. **等待态重复 Sync**：重传 Sync 覆盖首个入站时间戳（驻留锚点被污染）、`_arm_watchdog` 取消并重建看门狗（超时被顺延）、两路各多排一个 Sync → 每路发出 2 份 Sync。
2. **已配对态重复 Follow**：`status=="paired"` 使处理落入 else，状态被改回 `awaiting-sync` 并重新 arm 看门狗；看门狗到期后把已完成配对改成 `timeout/missing=unknown`，`stats.timeout` 多计。
3. **超时后重复 Sync**：timeout 记录被重传帧重新打开为 `awaiting-follow`、再次入队 → 超时结论不稳定、每路出现第 2 帧 Sync（复现脚本 `/tmp/ptp-work/repro_dup.py` 修复前实测：seq7001 两路实收时序 `[Sync, Sync, Follow_Up]`、状态打印为 `awaiting-sync`；seq7002 超时后重复 Sync 使状态回到 `awaiting-follow`、每路 Sync 计数翻倍）。
4. **暂缓态重复帧**：hold 的一路队列会为每个重复副本积压额外 OutItem，恢复后多发。

## R2. 修复内容（已核对的改动清单）

| 文件 | 改动 |
| --- | --- |
| `app/store.py` | `PairRecord` 新增 `sync_seen/follow_seen`（每类型首帧标记）、`sync_duplicates/follow_duplicates/late_frames` 计数、`last_duplicate_kind/wall`，并全部进入 `/api/pair` 序列化；`PathPairResult` 新增 `sync_forwarded`（与既有 `follow_forwarded` 对称）；`Store.stats` 新增 `duplicate_sync/duplicate_follow_up/late_after_timeout/egress_dup_suppressed`（reset 自动清零）。 |
| `app/engine.py` | 重写 `_handle_message` 为**首帧优先状态机**：① 同键（`PairKey`=domain+ClockIdentity+sourcePort+seq）同类型已见 → 计数 + `duplicate-frame` 事件后立即返回，**任何状态（awaiting-*/paired/timeout/hold）都不入队、不改首时间/首修正/首帧、不碰看门狗与 status**；② 该类型首帧但记录已 `timeout` → 记 `late-after-timeout`/`late_frames`，超时定稿不重开；③ 仅首帧写首次时间戳/摘要/`follow_msg` 并走配对。`OutItem` 新增 `recv_perf_ns`，Sync 驻留锚定**首个 Sync 项自带入站戳**。`_process_item` 增加每路每键每类型 `sync_forwarded/follow_forwarded` 出口兜底闸门（重复项在 `sendto` 前拦截并计 `egress_dup_suppressed`），Sync 发送后置 `sync_forwarded`；Follow 补偿严格用 `item.base_correction_raw`（首个 Follow 原值）+ 本路首个 Sync 驻留。新增 `inject_retransmit()` 脚本化真实 UDP 重传注入（Sync×(1+extra)、Follow×(1+extra)，副本分别落在等待/已配对态）。 |
| `app/api.py` | 新增 `POST /api/drill/retransmit`（`RetransmitRequest`，OpenAPI/Swagger `/docs` 可直接试调，路径数 19→**20**，版本 1.0.0→1.1.0，描述补充去重语义与手册链接）；`GET /api/residence` 每行补充 `sync_accepted/follow_up_accepted/sync_duplicates/follow_up_duplicates/late_frames_after_timeout` 与 `sync_forwarded`。 |
| `app/static/index.html` | 场景区新增紫色按钮 **⑤ UDP 重传: 同序号各发 3 份(去重演示)** 与 `retransmit()`；驻留表新增“重复 S/F”列（colspan 同步 10→11）；统计区新增“重传去重”计数行；面板提示指向 `docs/` 手册与演示脚本。内联 JS 通过 `node --check`。 |
| `scripts/ptp_drill.py` | 独立外部 UDP 客户端新增 `--sync-extra/--follow-extra/--repeat-gap-ms`（`send_with_repeats`），可从宿主机/另一容器复现真实重传（含 `--mode sync-only --sync-extra N` 超时后重传）。 |
| `scripts/demo_retransmit.py` | **新增**三步演示核验脚本：Act1 重复帧去重（11 项）、Act2 暂缓期间重传+恢复（12 项）、Act3 双向超时查询+超时后重传稳定（12 项，共 **35 项断言**），输出 transcript 与 `data/demo-duplicates-report.json`，失败退出码 1。 |
| `scripts/run_scenarios.py` | 新增 **S6 重传去重场景（16 项断言）**：S6a `retransmit` 2606 核对计数/首修正/每路两帧/修正链/全局计数；S6b 2607 超时后 3 个重复 Sync 核对结论稳定与 `stats.timeout=1`。E2E 总数 35→**51**。脚本现可导入 `app.ptp` 构造 HEX 走 `/api/drill/send-hex`。 |
| `tests/test_engine.py` | 新增 6 个回归测试（引擎测试 8→**14**，全套 16→**22**）：`test_09` 重复 Sync/Follow（含携带**不同 correction/时间戳的脏副本**）只收首帧、跨看门狗周期仍 paired；`test_10` hold B 期间脚本+HEX 重复帧不增队列、恢复后每路 1/1 且 B 驻留含暂缓；`test_11` Sync-only 超时后 3 个重复 Sync 结论/计数/实收稳定；`test_12` Follow-only 超时后重复 Follow 稳定且零出口；`test_13` `forward-raw` 超时策略下孤儿 Follow 及其重复只转发一份；`test_14` 直接向队列塞重复 OutItem 时出口兜底闸门拦截（`egress_dup_suppressed≥2`、实收仍 2 帧）。 |
| `docs/duplicate-retransmission-demo.md` | **新增** `/docs` 三步演示手册：去重语义与状态表、Act1/2/3 的 curl 与 Swagger 操作、预期值、最终轮实测数据、Compose 复跑命令。 |
| `docker-compose.yml` / `Dockerfile` | **保留并增强 Compose**：新增 `dup-demo` 服务（profile `demo`，依赖 `ptp-tc` 健康，跑 `demo_retransmit.py`，报告挂到 `./data`）；Dockerfile 增加 `COPY docs ./docs`。原有 `ptp-tc`/`drill`/`test` 三服务与端口/卷/健康检查不变。 |
| `README.md` | 顶部特性、入口表（20 路径+手册链接）、profile、本地核验命令、`/docs 操作路径`（新增第 0 步重传演示）、架构图去重层、目录与测试计数全部同步。 |

## R3. 自测与实测结果（交付前已跑）

环境：沙箱 Python 3.11.2，新建 `/tmp/ptpvenv` 安装 `requirements.txt`（fastapi 0.165.0 / uvicorn 0.55.0 / pydantic 2.14.4）；服务以与 Dockerfile CMD 相同的 `uvicorn app.api:app` 实跑于 127.0.0.1:8000，UDP 3190/3301/3302 真实环回。

1. **单元/引擎测试**：`python -m unittest discover -s tests` → **Ran 22 tests … OK**；最终代码连续 4 轮（含新增 test_13/14 后 3 轮）全部通过，耗时约 7s/轮，无时序 flake。`python -m compileall app scripts tests` 通过；仪表盘内联 JS `node --check` 通过。
2. **三步演示（对运行中的 HTTP 服务 + 真实 UDP）**：`python scripts/demo_retransmit.py` → **35/35 PASS，退出码 0，连跑 2 轮**；报告 `data/demo-duplicates-report.json`。最终轮关键数据：
   - Act1 seq=6101（原修正 4321ns，注入 Sync×3/Follow×3）：`sync_duplicates=2/follow_up_duplicates=2`，状态全程 paired；A 驻留 0.308283ms → Follow correction **312,604ns**（下游实收同值）；B 驻留 0.450271ms → **454,592ns**（下游同值）；两路 `sync_sent/follow_sent=1/1`。
   - Act2 seq=6202（hold B，暂缓期另发 HEX 重复对）：暂缓中 B 零实收、`sync_egress_wall=null`、去重 3/3、队列深度 ≤1；恢复后 B 实收 `[Sync,Follow_Up]` 两帧，驻留 **722.63204ms** → correction **722,632,140ns**（=100+722,632,040）；A 驻留 0.307933ms 不受影响；两路计数 1/1。
   - Act3 seq=6303/6304（超时 0.6s）：Sync-only → `timeout/missing=follow`，超时后 3 个重复 Sync 计 `sync_duplicates=3` 而结论不变、每路仍 1 帧 Sync、`stats.timeout=1`；Follow-only → `timeout/missing=sync`，2 个重复 Follow 被去重、drop 零出口；终态 `stats.timeout=2, late_after_timeout=0`。
3. **全量 E2E**：`python scripts/run_scenarios.py --base-url http://127.0.0.1:8000 --udp-host 127.0.0.1 --udp-port 3190` → **51/51 PASS，退出码 0**（日志 `/tmp/ptp-work/scenarios-final.log`，报告 `data/verify-report-dedup-final.json`）；S1–S5 原场景（120ms 延迟、乱序、hold、双向超时、外部 ptp_drill 子进程）无回归，S6 16 项全过。
4. **外部真实 UDP 重传抽查**：`python scripts/ptp_drill.py --seq 4401 --correction-ns 888 --sync-extra 2 --follow-extra 2` 实际发出 6 个 UDP 数据报；API 核对去重 2/2、首修正 888ns 保留，两路 captured 时序均为 `[Sync, Follow_Up]` 且修正链精确（A 202,731ns = 888+201,843；B 277,253ns = 888+276,365）。
5. **HTTP/文档面**：`GET /docs` → 200；`/openapi.json` 200 且含 `/api/drill/retransmit`（20 路径）；`GET /` 200 且含⑤号按钮；全部核验期间 uvicorn 日志无 traceback、无 HTTP 5xx（`5xx count: 0`），事件流无 `*-error`。
6. **Compose 校验**：下载 Docker Compose v2.29.7 独立二进制执行 `docker-compose -f docker-compose.yml --project-directory /workspace config --quiet` → **COMPOSE_CONFIG_VALID**；`--profile drill|test|demo` 分别渲染出 `ptp-tc+drill`、`ptp-tc+test`、`ptp-tc+dup-demo`，YAML 解析四个服务正常。

## R4. 需求逐条兑现

| 用户要求 | 兑现位置与证据 |
| --- | --- |
| 同一(domain、源时钟、源端口、序号)每种报文只接受首帧 | `engine._handle_message` 步骤 1/3 + `store.PairRecord.sync_seen/follow_seen`；`test_09`（含脏副本）、外部客户端抽查、Act1/S6a |
| 重复帧在等待、已配对、超时或一路暂缓时不得再次排队 | 去重早返回位于一切状态变更/入队/看门狗之前；`test_09`（等待+paired）、`test_10`（hold）、`test_11/12`（timeout）；Act2/Act3 |
| 不得改写首次时间/修正值或重开状态 | 首帧字段只写一次；重复分支不触碰；`test_09` 断言首 `origin_nanos=0`、首 correction=4321（副本带 9999ns/不同时间戳）；跨 0.5s 看门狗周期后仍 paired、`timeout=0` |
| 每路只发一份 Sync/Follow_Up | 入口去重 + 每路 FIFO 单 worker + 出口 `sync_forwarded/follow_forwarded` 兜底；`test_09/10/13/14` 与 Act1/2 的 `sync_sent/follow_sent=1/1`、captured 每路恰好 2 帧 |
| 按首个 Sync 的驻留补偿首个 Follow_Up | `OutItem.recv_perf_ns` 锚定首 Sync；修正链定点精确断言（`after_raw == before_raw + residence_ns*65536`），Act1/2/S6/外部抽查三方对账一致 |
| 缺帧超时结果保持稳定 | timeout 终态 + 重复帧不重 arm 看门狗；`test_11/12` 断言状态/missing/`stats.timeout` 不变；Act3 超时后 3+2 重传结论稳定 |
| 保留 Docker Compose | 原服务/端口/卷/healthcheck 全部保留，新增 `demo` profile；`compose config` 三 profile 校验通过 |
| 在 /docs 演示重复 Sync/Follow_Up、暂缓恢复、超时查询 | 新 `/api/drill/retransmit` 在 Swagger `/docs` 可见可试；`docs/duplicate-retransmission-demo.md` 给出 /docs+curl 三步手册与实测；仪表盘⑤号一键按钮；`scripts/demo_retransmit.py` 与 compose `dup-demo` 可留证 |
| 交付前核对改动并自测，说明已实现/实测/未完成 | 本节 + R3 实测 + R5 未完成项；报告 JSON 落 `data/` |

## R5. 未完成项 / 限制（如实说明）

1. **未在真实 Docker daemon 中构建/启动容器**：本沙箱无 `docker`/`podman` CLI 与 `/var/run/docker.sock`（仅有 `/usr/local/bin/docker-entrypoint.sh` 镜像内脚本），故 Compose 只做了 v2.29.7 `config` 静态校验；容器内 `dup-demo`/`drill`/`test` profile 的实际运行请在交付环境执行（命令见 `docs/duplicate-retransmission-demo.md` 第 5 节）。应用代码与 Dockerfile 基础镜像同版本 Python 3.11，且本地已用相同 uvicorn 入口实跑全部核验。
2. **出口兜底闸门没有在正常流量中触发**：入口首帧去重已保证重复项不入队，`egress_dup_suppressed` 实测为 0；该闸门由 `test_14` 直接注入重复 OutItem 验证，属纵深防御。
3. **超时后“缺失半的迟到首帧”策略取严**：本轮把 `timeout` 作为终态，超时后到达的**首个**缺失半帧也不重开配对（计 `late_after_timeout`），以满足“超时结果稳定”；这比首轮“迟到即重新配对”更严格。现有 22 个测试与 51 项 E2E 均不依赖旧的迟到重配行为。若业务希望“超时后宽限到达仍可配对”，可改为按可配置宽限期处理。
4. 沿用首轮限制：协议仅 Sync/Follow_Up 最小集；驻留为软件单调钟而非硬件时间戳；默认同进程 UDP 回环观测；内存态存储 + JSONL 审计；hold/delay 为应用层模拟。
5. 本轮新增的 `data/demo-duplicates-report.json`、`data/verify-report-dedup-final.json` 与既有 `data/verify-report-*.json` 同为运行产物（`.gitignore` 忽略 `/data/*.json`），作为实测证据保留在工作区。

---

# 附录：首轮交付报告（2026-12-02 初始版本，仍有效）

## 1. 任务要求与兑现情况

| 要求 | 兑现 |
| --- | --- |
| 用 FastAPI 做 PTPv2 双步透明时钟演练 | `app/api.py`（FastAPI + lifespan）、`app/engine.py`（TC 引擎）、`app/ptp.py`（PTPv2 线格式） |
| 经本地 UDP 收发 Sync 和 Follow_Up | 入站 `0.0.0.0:3190/udp`；每路出口真实 UDP `sendto` 到下游观测口 `3301/3302`；注入器与独立客户端均走真实 UDP 栈（含跨进程 `scripts/ptp_drill.py`） |
| 按时钟域、源端口标识、序号配对 | `PairKey(domainNumber, ClockIdentity 8B, sourcePortNumber, sequenceId)`，见 `app/ptp.py` |
| Follow_Up 可以先到 | Follow 先到时缓存原始帧、状态 `awaiting-sync`，Sync 到达即配对，记录 `order=follow-first`；已实测 |
| 配对超时就记录缺失 | 每对一个看门狗（默认 2s，可调 0.1–60s）；超时写 `status=timeout`、`missing=follow/sync`、事件流与 `data/events.jsonl`；已实测两个方向 |
| 每个出口先发 Sync 再发 Follow_Up | 每路独立 FIFO `asyncio.Queue` + 单 worker，Sync 入队先于 Follow；下游实收顺序断言为 `[Sync, Follow_Up]` |
| Sync 从入站到本口发出的时长加到 Follow_Up 原修正值 | 入站回调打 `perf_counter_ns`，Sync `sendto` 前再打戳，`residence=t_out-t_in`；Follow 发送前 `correctionRaw += residence_ns*65536`（IEEE 1588 64 位定点、低 16 位小数 ns），并改写报文偏移 8；下游实测修正值与核算一致 |
| 从 /docs 调换入包顺序 | `POST /api/drill/reorder`（先发 Follow_Up 后发 Sync）；另有通用 `/api/drill/burst` 的 `order` 参数、`/api/drill/send-hex` |
| 暂缓一路出口 | `POST /api/paths/path-a|path-b/hold`、`/resume`、`/control`；每路独立闸门，hold 只阻塞本路 worker |
| 查看两路实收报文和修正值 | `GET /api/paths/{path}/captured`（实际收包解析，含 HEX/时间戳/correction）、`GET /api/residence`（配对×路径扁表）、`GET /api/pairs`、`GET /api/pair`、中文仪表盘 `/` |
| 一路暂缓时另一路照常转发 | S3 实测：B 暂缓期间 A 收齐 Sync+Follow、驻留 0.36ms；B 零实收且记录显示 Sync 未出口；恢复后 B 补出 |
| 用 Docker Compose 启动 | `Dockerfile`（python:3.11-slim）+ `docker-compose.yml`（`ptp-tc` 主服务，`drill`/`test` 两个 profile）；`docker-compose config` 校验通过 |
| 交付前核对改动、试跑单口延迟/乱序/配对超时、写明功能/实测/待补 | 见第 3、4、6 节；核验脚本 `scripts/run_scenarios.py` 可复跑，报告在 `data/verify-report-*.json` |

## 2. 做成的功能清单

1. **PTPv2 最小线协议栈**：构造/解析 44 字节 Sync（type `0x0`，control `0x00`）与 Follow_Up（type `0x8`，control `0x03`），含 34 字节头（domain、flags twoStep、correctionField 有符号定点、sourcePortIdentity、sequenceId）与 48 位秒+32 位纳秒时间戳；correction 定点编解码与帧内修正改写；非法帧计数并记事件。
2. **双路透明时钟转发引擎**：两路（`path-a`/`path-b`，标签可经环境变量改）各自拥有 UDP 出口、FIFO 队列、worker、暂缓闸门、人为延迟、计数与最近驻留；单路异常隔离。
3. **配对与超时状态机**：`pending → awaiting-follow/awaiting-sync → paired`，或 `→ timeout(missing=…)`；支持乱序（Follow 先到）缓存；超时策略 `drop`（默认，孤儿 Follow 丢弃并标注）或 `forward-raw`（原样转发）。
4. **驻留核算与修正注入**：按路测量 Sync 入站→发出驻留（单调钟 ns），把该路驻留精确加到 Follow_Up 原 correction；API 同时给出原修正、补入 ns、新修正、下游实收 correction 三方对账。
5. **内置双下游观测口**：引擎在同进程绑定 `0.0.0.0:3301/3302` 两个真实 UDP sink，出口报文经 UDP 回环到达后解析留档（环形缓存每路 1000 帧），因此"两路实收报文"是真实 socket 收包而非发送侧自记。
6. **FastAPI 控制/观测面（19 个路径，全部在 /docs 可见可试）**：
   - 系统：`GET /healthz`、`GET /api/stats`、`GET /api/events`、`POST /api/reset`
   - 配置：`GET/PUT /api/config`（配对超时、超时动作）
   - 路径：`GET /api/paths`、`POST /api/paths/{id}/hold|resume|delay|control`、`GET /api/paths/{id}/captured`
   - 配对/驻留：`GET /api/pairs`、`GET /api/pair`、`GET /api/residence`
   - 注入：`POST /api/drill/burst|reorder|sync-only|follow-only|send-hex`（均经本地 UDP 打入入站口）
7. **零依赖中文仪表盘** `/`：场景按钮（正常/乱序/仅 Sync/仅 Follow）、两路卡片（暂缓/恢复/单口延迟）、驻留对账表、两路实收表、事件流、1–5s 自动刷新。
8. **可复跑的演练与核验工具**：
   - `scripts/ptp_drill.py`：纯标准库独立 UDP GM 客户端（支持顺序/单帧/多对/序号/原修正）；
   - `scripts/collector.py`：独立下游采集器（可在容器外或另一主机抓 3301/3302）；
   - `scripts/run_scenarios.py`：35 项断言的端到端核验，输出人类可读表 + JSON 报告，失败退出码 1；
   - `tests/`：16 个 unittest（编解码 8 + 引擎真实 UDP 环回 8），可在容器 `test` profile 或本地直接跑。
9. **容器化与审计**：Dockerfile 健康检查；Compose 映射 8000/tcp 与 3190、3301、3302/udp，挂载 `./data`；关键生命周期事件追加 `data/events.jsonl`（实测 163+ 行）。

## 3. 交付前核对：改动与质量检查

- `git status`：初始提交 `8510c33` 不含任何跟踪文件（空树），工作区原有内容只有 `.git`；本次新增：
  - 应用：`app/`（`__init__.py`、`__main__.py`、`config.py`、`ptp.py`、`store.py`、`engine.py`、`api.py`、`static/index.html`，约 2300 行含页面）
  - 脚本：`scripts/ptp_drill.py`、`scripts/collector.py`、`scripts/run_scenarios.py`
  - 测试：`tests/test_ptp_codec.py`、`tests/test_engine.py`
  - 部署：`Dockerfile`、`docker-compose.yml`、`requirements.txt`、`.dockerignore`、`.gitignore`
  - 文档：`README.md`、本文件 `DELIVERY.md`
  - 运行产物（gitignore：`data/*.json`、`data/*.jsonl`、`*.log`、`__pycache__/`）：`data/verify-report*.json`、`data/events.jsonl`
- 静态/导入检查：`python -m compileall app scripts tests` 通过；`import app.api` 通过（FastAPI 0.165 / Pydantic 2.14，与 `requirements.txt` 的 `fastapi>=0.115,<1.0` 兼容）。
- 自动化测试：`python -m unittest discover -s tests` → **Ran 16 tests … OK**（开发中连跑多轮，最终代码上再跑仍 16/16）。
- 编排校验：用 Docker Compose v2.29.7 独立二进制执行 `docker-compose config --quiet` → **COMPOSE_CONFIG_VALID**；YAML 解析三个服务（`ptp-tc`、`drill[profile drill]`、`test[profile test]`）正常。
- HTTP 冒烟：`GET /docs` 200（Swagger）、`GET /` 200（仪表盘 18.9KB）、`GET /openapi.json` 200 且列出 19 个路径；服务日志无异常回调。

## 4. 实测结果

### 4.1 单元/引擎测试（真实 asyncio UDP 环回，端口内核分配）

```
python -m unittest discover -s tests
Ran 16 tests in 2.3s
OK
```

覆盖：44B 帧布局/字段偏移、时间戳往返、correction 定点（含负值）、驻留累加改帧、配对键相等性、垃圾帧拒绝；引擎侧：sync-first 修正链精确相等、follow-first 乱序配对与出口顺序、仅 Sync 超时缺 Follow、仅 Follow 超时丢孤儿、hold B 时 A 照常且 B 驻留含暂缓时长（断言 ≥250ms）、A 路 80ms 延迟被驻留捕获且两路差值 >50ms、测试侧独立 socket 外部 UDP 入站、reset 清空后可继续服务。

### 4.2 端到端场景核验（对运行中的 uvicorn + 真实 UDP）

命令：`python scripts/run_scenarios.py --base-url http://127.0.0.1:8000 --udp-host 127.0.0.1 --udp-port 3190`
结果：**35/35 断言通过，退出码 0**；同一脚本连续跑 3 轮（含 lifespan 重构后的最终代码轮）全部 35/35。下表为**最终代码轮**实测（报告：`data/verify-report-final.json`）：

| 场景 | 序号 | 实测关键数据 | 核对结论 |
| --- | --- | --- | --- |
| S1 单口延迟（A 设 120ms，原修正 2500ns） | 2101 | **A 驻留 120.543588 ms** → 新修正 **120,546,088 ns**（=2500+120,543,588），下游实收 Follow correction=120,546,088 ns；**B 驻留 0.165178 ms** → 新修正 167,678 ns，下游一致 | A 精确覆盖人为延迟；B 基线亚毫秒；修正链三方一致 |
| S2 乱序（`/api/drill/reorder`，Follow 先到 gap 60ms） | 2202 | 配对 `order=follow-first`，事件含 `follow-buffered`；两路出口实收顺序均为 `[Sync, Follow_Up]`；A 补驻留 753,880 ns（0.754ms）、B 1,061,257 ns（1.061ms），与下游实收一致 | 乱序可配对、顺序不乱、修正照补 |
| S3 暂缓一路（hold B 约 0.83s） | 2303 | 暂缓期间 A 收齐两帧、驻留 0.359479ms；**B 零实收**且记录 `sync_egress_wall=null`；恢复后 B 按序补出，**B 驻留 834.005011 ms** → 修正 834,005,011 ns；A 修正 359,479 ns 不受影响 | 一路暂缓另一路照常；暂缓时长如实计入 B 驻留 |
| S4 配对超时（超时设 0.6s） | 2404/2405 | 仅 Sync → `timeout/missing=follow`，两路各实收 1 帧 Sync、无 Follow；仅 Follow → `timeout/missing=sync`，两路零实收、`follow_forwarded=false`，备注"缓存丢弃" | 缺失均记录；Sync 始终先转发；孤儿 Follow 默认不误导修正 |
| S5 外部 UDP 客户端（`scripts/ptp_drill.py` 子进程 → :3190） | 2506 | 客户端退出码 0；配对成功；两路均收到转发；A 驻留 259,744 ns（0.260ms）、B 385,111 ns（0.385ms），修正链一致 | 非 API 注入的真实外部 UDP 路径打通 |

三轮 S1 的 A 驻留分别为 120.803 / 120.442 / 120.544 ms（设定 120ms），S3 的 B 驻留为 834.152 / 834.498 / 834.005 ms（暂缓窗口约 0.83s），重复性良好；基线转发驻留（无人工控制）在 0.16–1.2ms 量级，来自 asyncio 调度与 UDP 回环。

## 5. Docker Compose 启动方式（在有 Docker 的环境执行）

```bash
cd /workspace
docker compose up --build          # 然后浏览器开 http://localhost:8000/docs 或 /
docker compose --profile drill run --rm drill   # 容器内复跑 35 项核验
docker compose --profile test run --rm test     # 容器内跑 16 个单测
```

本沙箱环境**没有 docker/podman 可执行文件、没有 root/sudo、也没有 `/var/run/docker.sock`**，因此无法在此实际构建/启动容器。作为替代验证：

- `docker-compose.yml` 已用 Docker Compose v2.29.7 `config` 校验通过；
- 服务用与 Dockerfile `CMD` 相同的入口（`uvicorn app.api:app --host 0.0.0.0 --port 8000`，镜像内另设 `PYTHONPATH=/app`）在 Python 3.11 虚拟环境 + fastapi 0.165/uvicorn 0.55 实跑，全部场景通过；
- 引擎只依赖 Python 标准库 asyncio/socket 与 `app.ptp`，`requirements.txt` 仅 fastapi/uvicorn（均有 linux wheel），`python:3.11-slim` 基础镜像与本地运行时同版本。

## 6. 待补项 / 已知限制

1. **容器内实跑待目标环境复验**：本沙箱无 Docker daemon；请在交付环境执行上面的 Compose 命令，并可用 `drill`/`test` profile 一键留证。
2. **协议范围是演练最小集**：只实现 Sync/Follow_Up（44B）与本场景需要的字段；未实现 Announce、Delay_Req/Delay_Resp、Pdelay 系列、TLV、单播/IPv6、VLAN，也未使用 PTP 标准 UDP 319（事件）/320（通用）分离端口（演练统一 3190，可经 `INGRESS_PORT` 改）。
3. **时间戳为软件单调钟**：驻留用 `time.perf_counter_ns()` 在 UDP 回调/`sendto` 前后测量，反映应用转发与队列延迟（实测亚毫秒~毫秒级抖动），不是网卡硬件时间戳；与真实软件交换机/硬件 TC 的逐端口驻留分布会有差异。
4. **默认观测拓扑为同进程回环**：两个下游 sink 与 TC 同容器（`127.0.0.1:3301/3302`），保证自洽演练与"实收"可核对；对接真实交换机或独立采集点时，用 `PATH_A_TARGET_HOST/PORT`、`PATH_B_TARGET_HOST/PORT` 指向对端，外部用 `scripts/collector.py`、tcpdump 或 Wireshark 交叉验证（注意 Compose 已发布 3301/3302 UDP）。
5. **运行态为内存存储**：配对/实收/事件是环形缓存，服务重启清空；持久化只有 `data/events.jsonl` 追加审计。API 无鉴权且默认绑 `0.0.0.0`，仅限隔离演练网络；如需长期运行可加认证与 SQLite/时序库。
6. **hold/delay 是应用层模拟**：队列闸门与 `asyncio.sleep` 用于确定性复现"暂缓一路/单口延迟"并让驻留测量如实反映，不等同真实交换机 QoS/端口阻塞；核验阈值（如延迟 ≥100ms、暂缓驻留 ≥700ms）按本机余量设定，慢 CI 上可放宽 `scripts/run_scenarios.py` 内常量。
7. **可继续增强**：GitHub Actions 跑 unittest + 起服务跑 `run_scenarios.py`；Prometheus 指标（配对超时数、各路驻留直方图）；与 linuxptp/ptp4l 或真实 GM 的互通测试；把仪表盘的手动操作沉淀为一键场景剧本（API 已全部具备）。

## 7. 复现实验的最短路径

```bash
# 终端 A: 启动服务(有 Docker 用 docker compose up --build; 否则本地)
pip install -r requirements.txt
python -m uvicorn app.api:app --host 0.0.0.0 --port 8000

# 浏览器: http://localhost:8000/docs
#   1) POST /api/drill/reorder            -> 看 /api/residence 中 order=follow-first
#   2) POST /api/paths/path-b/hold        -> POST /api/drill/burst 正常一对
#      GET /api/paths/path-b/captured     -> 空; GET /api/paths/path-a/captured -> 两帧
#   3) POST /api/paths/path-b/resume      -> B 路补出, 驻留含暂缓时长
#   4) PUT /api/config {"pair_timeout_s":0.6} -> POST /api/drill/sync-only
#      GET /api/pairs?status=timeout      -> missing=follow
# 终端 B(可选, 自动断言):
python scripts/run_scenarios.py
```
