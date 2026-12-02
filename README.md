# PTPv2 双步透明时钟演练台（两路驻留时间核对）

更换机房软件交换机后，用本演练台核对**两路 PTP 转发各自补了多少驻留时间（residence time）**。
FastAPI 提供控制/观测 API 与中文仪表盘，引擎在本地经真实 UDP 收发 PTPv2 双步报文
（`Sync` + `Follow_Up`），模拟一台双出口透明时钟（TC）。

- 配对键：**时钟域 domainNumber + 源端口标识 sourcePortIdentity（ClockIdentity+portNumber）+ sequenceId**
- **UDP 重传去重**：同一配对键下 Sync / Follow_Up **每种报文只接受首帧**；重复帧在等待、已配对、
  超时定稿或某路暂缓时都只计数记事件，不重复排队、不改写首次时间/修正值、不重开状态；
  每路每序号只发一份 Sync/Follow_Up，首个 Follow 按**首个 Sync 的驻留**补偿；缺帧超时结论稳定
- `Follow_Up` 允许先到：先缓存，`Sync` 到达后配对；超过配对超时仍缺一半则记录 `timeout/missing`
- 每条出口路径独立 FIFO：**先发出 Sync，再发出 Follow_Up**
- 驻留 = 该路 `Sync` 从入站 UDP 回调到本口 `sendto` 的单调时钟时长（`perf_counter_ns`）
- 转发 `Follow_Up` 前，把 **本路驻留（ns，按 PTP correctionField 的 2^-16 ns 定点编码）加到原修正值**
- 可从 `/docs` 一键注入**重复 Sync/Follow_Up**（`POST /api/drill/retransmit`）、调换入包顺序、
  暂缓/恢复任一路出口、设置单口延迟；实时查看两路实收报文与修正值
- 三步演示手册（重复去重 / 暂缓恢复 / 超时查询，含 curl 与实测数据）：**[docs/duplicate-retransmission-demo.md](docs/duplicate-retransmission-demo.md)**

## 快速开始（Docker Compose）

```bash
docker compose up --build          # 启动服务, 首次构建约 1~2 分钟
```

启动后：

| 入口 | 地址 | 说明 |
| --- | --- | --- |
| 仪表盘 | http://localhost:8000/ | 中文操作面 + 两路实收/驻留表，1~2s 自动刷新 |
| Swagger /docs | http://localhost:8000/docs | 全部 API 可在线试调（含 `/api/drill/retransmit` 重传去重演示） |
| OpenAPI | http://localhost:8000/openapi.json | 20 个路径 |
| 重复帧演示手册 | [docs/duplicate-retransmission-demo.md](docs/duplicate-retransmission-demo.md) | 重复 Sync/Follow、暂缓恢复、超时查询三步 curl + 实测 |
| 健康检查 | http://localhost:8000/healthz | |

UDP 端口（已映射到宿主机）：

- `3190/udp`：PTP 入站口（外部 GM / `scripts/ptp_drill.py` 可直接发报文）
- `3301/udp`、`3302/udp`：A/B 两路下游观测口（容器内引擎默认把转发报文发往同进程内置 sink，
  也可用 `scripts/collector.py` 或 tcpdump/Wireshark 在外部采集）

可选 profile：

```bash
# 容器内自动跑完整场景核验(单口延迟/乱序/暂缓/超时/重传去重/外部UDP), 结果写入 ./data/verify-report.json
docker compose --profile drill run --rm drill

# 容器内跑重复帧三步演示(重复去重/暂缓恢复/超时查询, 35 项断言), 写入 ./data/demo-duplicates-report.json
docker compose --profile demo run --rm dup-demo

# 容器内跑 22 个编解码+引擎单元测试
docker compose --profile test run --rm test
```

停止：`docker compose down`；审计日志在宿主机 `./data/events.jsonl`。

## 不用 Docker 的本地运行

需要 Python 3.11+（仅运行服务需要 fastapi + uvicorn；测试与演练客户端只用标准库 + `app.ptp`）：

```bash
python3 -m venv .venv && . .venv/bin/activate
pip install -r requirements.txt
python -m uvicorn app.api:app --host 0.0.0.0 --port 8000
# 或: python -m app
```

另开终端跑核验（会自动起场景并断言 51 项，含 S6 重传去重）：

```bash
python scripts/run_scenarios.py --base-url http://127.0.0.1:8000 \
    --udp-host 127.0.0.1 --udp-port 3190 \
    --report data/verify-report.json
```

重复帧三步演示（35 项断言：重复 Sync/Follow 去重、暂缓恢复、超时查询）：

```bash
python scripts/demo_retransmit.py --base-url http://127.0.0.1:8000 \
    --report data/demo-duplicates-report.json
```

也可以用独立 UDP 客户端手工打报文（`--sync-extra/--follow-extra` 模拟 UDP 重传）：

```bash
python scripts/ptp_drill.py --order follow-first --gap-ms 80 --seq 3001   # 调换顺序
python scripts/ptp_drill.py --mode sync-only --seq 3002                   # 配对超时(缺 Follow)
python scripts/ptp_drill.py --seq 3003 --sync-extra 2 --follow-extra 2    # 同序号各重传 2 副本
python scripts/collector.py --port 3301 --name A路                         # 外部采集某一路
```

## /docs 操作路径（对应演练动作）

0. **重复帧去重（本轮重点，完整手册见 [docs/duplicate-retransmission-demo.md](docs/duplicate-retransmission-demo.md)）**：
   `POST /api/drill/retransmit`，body `{"sequence_id":6101,"correction_ns":4321,"sync_extra":2,"follow_extra":2}`
   —— 同序号 Sync/Follow 各发首帧+2 个重传副本；随后 `GET /api/pair?sequence_id=6101`
   应见 `sync_duplicates=2 / follow_up_duplicates=2`、状态仍 `paired`，两路 captured 各仅 `[Sync, Follow_Up]`。
   一键脚本：`python scripts/demo_retransmit.py`（35 项断言，含暂缓期间重传与超时后重传）。
1. **正常基线**：`POST /api/drill/burst`，body `{"order":"sync-first","gap_ms":30}`
2. **调换入包顺序**：`POST /api/drill/reorder`（先发 Follow_Up 再发 Sync）
3. **暂缓一路出口**：`POST /api/paths/path-b/hold`（恢复用 `/api/paths/path-b/resume`）；
   暂停期间 B 路报文在队列积压、零实收，A 路照常；恢复后 B 按序补出，驻留含暂缓时长；
   暂缓期间到达的重传副本同样被首帧去重，不会增加队列项
4. **单口延迟**：`POST /api/paths/path-a/delay`，`{"delay_ms":120}` —— 延迟计入该路驻留
5. **配对超时**：`PUT /api/config` `{"pair_timeout_s":0.6}` 后调 `/api/drill/sync-only` 或 `/api/drill/follow-only`；
   超时定稿后再发重复帧，`status/missing` 与每路实收保持稳定（S6/Act3 已断言）
6. **查看结果**：
   - `GET /api/residence`：每个配对 × 每路一行（驻留 ms、原修正、补入 ns、新修正、`sync_duplicates/follow_up_duplicates`）
   - `GET /api/pairs` / `GET /api/pair?sequence_id=...`：配对状态、顺序、missing、去重计数、各路核算
   - `GET /api/paths/path-a/captured`、`.../path-b/captured`：两路观测口**实际收到**的报文（含 HEX 与修正值）
   - `GET /api/events?kind=duplicate-frame`：被丢弃的重复帧明细；`GET /api/stats` 看全局去重计数
   - `GET /api/events`：全链路事件；`POST /api/reset` 清空运行记录

## 架构

```
 GM/演练客户端 (scripts/ptp_drill.py 或 /api/drill/* 注入器)
   │  UDP Sync(0x0) / Follow_Up(0x8), PTPv2 44B
   ▼
 ingress :3190 (asyncio DatagramProtocol, 收包即打 perf_counter_ns)
   │  parse_message → PairKey(domain, clockId, port, seq)
   ▼
 PairManager (Store)
   ├─ 首帧去重: 键=(domain,clockId,port,seq)+类型; Sync/Follow 各只接受首帧
   │           重复帧(等待/paired/timeout/hold 任一状态) -> 计数+duplicate-frame 事件后丢弃
   ├─ Sync 先到: 建记录, 两路立刻各排一个 Sync 任务(携带首帧入站戳); 启动超时看门狗
   ├─ Follow 先到: 缓存首个 follow_msg, 状态 awaiting-sync; Sync 到达后配对并按序补排
   ├─ 配对成功: status=paired, order=sync-first|follow-first, 取消看门狗
   ├─ 超时定稿: status=timeout, missing=follow|sync; 之后任何帧不重开结果
   │            事件+JSONL 记录; 孤儿 Follow 默认 drop(可配置 forward-raw)
   │
   ├──► PathWorker A (独立 asyncio.Queue + gate Event + delay_ms + 每键每类型出口兜底)
   │       Sync: (可选延迟) → sendto 前打 t_out → residence = t_out - 首个 Sync 的 t_in
   │       Follow: 排在 Sync 后 → correction_raw += residence_ns*65536 → 改写偏移8 → sendto
   │       ▼ UDP → 内置 sink :3301 → 解析实收留档 /api/paths/path-a/captured
   └──► PathWorker B (独立队列/闸门/延迟) → sink :3302 → /api/paths/path-b/captured
```

关键隔离性：两路各有独立队列与 worker；`hold` 只清该路 `gate`，另一路不受影响；
单路处理异常被捕获并计数，不会拖垮另一路或 API。入口去重 + 出口 `sync_forwarded/
follow_forwarded` 双保险保证重传场景下每路每序号只发出一份 Sync/Follow_Up。

## 目录

```
app/
  ptp.py            PTPv2 Sync/Follow_Up 线格式编解码、correction 定点、PairKey
  config.py         环境变量配置(端口/超时/路径/策略)
  store.py          配对记录(含首帧/去重计数)、两路实收环形缓存、事件流、JSONL 审计
  engine.py         UDP 入站/sink/出口 transport、首帧去重状态机、配对看门狗、双路 worker、注入器(含 retransmit)
  api.py            FastAPI 路由(20 路径)、lifespan、Pydantic 模型
  static/index.html 零依赖中文仪表盘(含重传演示按钮与去重列)
docs/
  duplicate-retransmission-demo.md  重复去重/暂缓恢复/超时查询 三步 /docs 演示手册(curl+实测)
scripts/
  ptp_drill.py      独立 stdlib UDP GM 客户端(支持 --sync-extra/--follow-extra 重传)
  collector.py      独立 UDP 下游采集器
  run_scenarios.py  端到端 51 项断言核验(报告 JSON + 退出码, 含 S6 重传去重)
  demo_retransmit.py 重复帧三步演示 35 项断言(报告 data/demo-duplicates-report.json)
tests/
  test_ptp_codec.py 编解码/定点修正/配对键(8)
  test_engine.py    真实 UDP 环回引擎测试(14, 含 test_09~14 重传去重/暂缓/超时/出口兜底回归)
docker-compose.yml  ptp-tc + drill/demo/test 三个 profile
Dockerfile          python:3.11-slim + uvicorn(COPY docs)
```

## 测试

```bash
python -m unittest discover -s tests -v     # 22 个测试(8 编解码 + 14 引擎)
python scripts/demo_retransmit.py           # 需先启动服务; 重复/暂缓/超时 35 项演示断言
python scripts/run_scenarios.py            # 需先启动服务, 51 项 E2E 断言(含 S6)
```

实测结果与环境限制见 **[DELIVERY.md](DELIVERY.md)**；本轮重传修复的交付说明见 DELIVERY.md 顶部
“第二轮修复”章节与 **[docs/duplicate-retransmission-demo.md](docs/duplicate-retransmission-demo.md)**。
