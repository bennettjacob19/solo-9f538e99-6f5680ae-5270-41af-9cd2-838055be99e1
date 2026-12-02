# /docs 演示手册：UDP 重传去重 · 暂缓恢复 · 超时查询

本手册对应本轮修复：**PTP 透明时钟收到 UDP 重传时，同一序号的 Sync / Follow_Up 可能重复进入**。
所有演示都可以直接在 Swagger UI（<http://localhost:8000/docs>）里点 “Try it out” 执行，
也可以用下面的 `curl` 复现；仓库还提供一键脚本 `scripts/demo_retransmit.py`（35 项断言）。

- 服务启动：`docker compose up --build`（或本地 `python -m uvicorn app.api:app --host 0.0.0.0 --port 8000`）
- 仪表盘：<http://localhost:8000/>（场景区新增紫色按钮 **⑤ UDP 重传: 同序号各发 3 份(去重演示)**，驻留表新增“重复 S/F”列）
- 一键核验：`python scripts/demo_retransmit.py`（报告 `data/demo-duplicates-report.json`）
- Compose 一键核验：`docker compose --profile demo run --rm dup-demo`

---

## 0. 修复语义（先读）

去重键 = **PairKey + 报文类型**：

```
(domainNumber, sourceClockId[8B], sourcePortNumber, sequenceId)  ×  { Sync, Follow_Up }
```

规则：

1. 每个键下，**Sync 只接受首帧、Follow_Up 只接受首帧**；首帧的入站时间戳、`correctionField`
   原值、原始帧只记录一次，之后永不被覆盖。
2. 重复副本无论到达时配对记录处于 `awaiting-follow`（Sync 已到等 Follow）、
   `awaiting-sync`（Follow 先到等 Sync）、`paired`（已配对）、`timeout`（已超时定稿），
   还是某条出口路径正被 `hold` 暂缓，都只做两件事：计数（`sync_duplicates` /
   `follow_up_duplicates`，全局 `stats.duplicate_sync` / `duplicate_follow_up`）和写一条
   `duplicate-frame` 事件，然后**直接丢弃**：
   - 不向任何一路 `asyncio.Queue` 再次入队；
   - 不改写首次时间 / 首次修正值 / 缓存的首个 Follow 帧；
   - 不取消、不重建配对看门狗，不改变 `status / order / missing`。
3. 配对一旦 `timeout` 即**定稿**：之后到达的任何帧（含缺失半的迟到首帧）都不重开结果
   （计入 `late_after_timeout` / `late-after-timeout` 事件），保证“缺帧超时结果稳定”、
   `stats.timeout` 每个缺帧配对只加一次。
4. 两路出口各有独立 FIFO + worker，且 worker 在 `sendto` 前还有每路每键每类型的
   `sync_forwarded / follow_forwarded` 兜底闸门：**每路每个序号只发出一份 Sync、一份 Follow_Up**。
5. Follow_Up 的修正补偿锚定**首个 Sync 出队项自带的入站时间戳**：
   `correction_after_raw = 首个 Follow 的 correction_raw + 本路首个 Sync 驻留_ns × 65536`，
   与重复帧、队列等待、暂缓时长的关系保持不变（暂缓时长如实计入驻留）。

> 真实 UDP 重传的副本与首帧字节相同；自动化测试 `tests/test_engine.py::test_09` 还故意发送
> **携带不同 correction / 时间戳的“脏副本”**，断言首帧值不被改写。

---

## 1. 演示一：重复 Sync / Follow_Up（等待态 + 已配对态）

在 `/docs` 中找到 **`POST /api/drill/retransmit`**（标签“演练注入(经UDP)”），请求体：

```bash
curl -sS -X POST http://127.0.0.1:8000/api/drill/retransmit \
  -H 'Content-Type: application/json' \
  -d '{"sequence_id":6101,"correction_ns":4321.0,
       "sync_extra":2,"follow_extra":2,"first_gap_ms":40,"repeat_gap_ms":25}'
```

发送序列（全部经真实本地 UDP 进入 `:3190`）：

```
Sync#1(首) → Sync#dup1 → Sync#dup2      # 此时记录处于 awaiting-follow
→ Follow_Up#1(首, 触发配对) → Follow_Up#dup1 → Follow_Up#dup2   # 此时已 paired
```

查询配对记录（`GET /api/pair`，或 `/docs` 里的 `GET /api/pair`）：

```bash
curl -sS "http://127.0.0.1:8000/api/pair?sequence_id=6101" | python -m json.tool
```

关键预期（实测见第 4 节）：

- `status = "paired"`、`order = "sync-first"`；
- `sync_accepted = true`、`follow_up_accepted = true`；
- `sync_duplicates = 2`、`follow_up_duplicates = 2`；
- `follow_up.correction_ns = 4321.0`（首个 Follow 的修正，未被副本改写）；
- 两条 `paths[]` 中 `sync_forwarded = true`、`follow_forwarded = true`，
  `correction_after_ns − correction_before_ns ≈ residence_ns`。

查询两路**下游观测口实际收到**的报文（不是发送侧自记）：

```bash
curl -sS "http://127.0.0.1:8000/api/paths/path-a/captured?sequence_id=6101"
curl -sS "http://127.0.0.1:8000/api/paths/path-b/captured?sequence_id=6101"
```

每路都必须恰好是时间正序的两帧：

```
Sync(correction=0) → Follow_Up(correction = 4321 + 本路驻留 ms×1e6)
```

事件流里可以看到 6 条入站相关动作中的去重记录：

```bash
curl -sS "http://127.0.0.1:8000/api/events?kind=duplicate-frame&limit=20"
```

也可以用独立 UDP 客户端从宿主机/另一容器复现真实重传：

```bash
python scripts/ptp_drill.py --host 127.0.0.1 --port 3190 \
    --seq 4401 --correction-ns 888 --sync-extra 2 --follow-extra 2 --repeat-gap-ms 25
```

---

## 2. 演示二：一路暂缓期间的重复帧 + 恢复补出

```bash
# 1) 清空记录，把 B 路闸门关闭（A 路不受影响）
curl -sS -X POST http://127.0.0.1:8000/api/reset
curl -sS -X POST http://127.0.0.1:8000/api/paths/path-b/hold \
  -H 'Content-Type: application/json' -d '{"held":true}'

# 2) 暂缓期间注入“带重传”的一对（Sync×3 / Follow×3）
curl -sS -X POST http://127.0.0.1:8000/api/drill/retransmit \
  -H 'Content-Type: application/json' \
  -d '{"sequence_id":6202,"correction_ns":100.0,
       "sync_extra":2,"follow_extra":2,"first_gap_ms":20,"repeat_gap_ms":20}'

# 3) 暂缓窗口中段，再用原始 HEX 接口补打一对重复副本（可选，强化覆盖）
SYNC_HEX=$(python -c "import sys; sys.path.insert(0,'.'); from app.ptp import build_sync; print(build_sync(sequence_id=6202).hex())")
FOLLOW_HEX=$(python -c "import sys; sys.path.insert(0,'.'); from app.ptp import build_follow_up; print(build_follow_up(sequence_id=6202, correction_ns=100.0).hex())")
curl -sS -X POST http://127.0.0.1:8000/api/drill/send-hex \
  -H 'Content-Type: application/json' \
  -d "{\"frames_hex\":[\"$SYNC_HEX\",\"$FOLLOW_HEX\"],\"gap_ms\":50}"

# 4) 暂缓期间查询：B 路零实收、Sync 未出口；去重计数应为 3/3
curl -sS "http://127.0.0.1:8000/api/paths/path-b/captured?sequence_id=6202"
curl -sS "http://127.0.0.1:8000/api/pair?sequence_id=6202" | python -m json.tool
curl -sS http://127.0.0.1:8000/api/paths | python -m json.tool   # path-b queue_depth<=1

# 5) 恢复 B 路
curl -sS -X POST http://127.0.0.1:8000/api/paths/path-b/resume
```

预期：

- 暂缓期间 `path-b/captured?sequence_id=6202` 为空，配对记录里 B 的
  `sync_egress_wall = null`；A 路已收齐 `[Sync, Follow_Up]`。
- `sync_duplicates = 3`（脚本 2 + HEX 1）、`follow_up_duplicates = 3`；
  B 的 `queue_depth` 最多为 1（仅配对时排的那一个 Follow；Sync 项已被 worker
  取走并停在闸前），重复帧从未入队。
- 恢复后 B 路实收恰为 `[Sync, Follow_Up]` 两帧；B 的 `residence_ms` 包含整段暂缓
  （脚本实测约 **723 ms**，阈值断言 ≥600 ms），A 路驻留仍为亚毫秒。
- `GET /api/paths` 中两路 `sync_sent = 1`、`follow_sent = 1`
  （`/api/reset` 已把计数清零，本次只有 seq=6202 一个键）。

---

## 3. 演示三：缺帧超时查询 + 超时后的重传

```bash
# 1) 把配对超时调到 0.6s（对新配对生效），清空记录
curl -sS -X PUT http://127.0.0.1:8000/api/config \
  -H 'Content-Type: application/json' \
  -d '{"pair_timeout_s":0.6,"timeout_action":"drop"}'
curl -sS -X POST http://127.0.0.1:8000/api/reset

# 2) 只发 Sync（不发 Follow_Up）
curl -sS -X POST http://127.0.0.1:8000/api/drill/sync-only \
  -H 'Content-Type: application/json' -d '{"sequence_id":6303}'

# 3) 轮询/查询超时结果（/docs 里 GET /api/pair 也可直接试）
curl -sS "http://127.0.0.1:8000/api/pair?sequence_id=6303" | python -m json.tool
curl -sS "http://127.0.0.1:8000/api/pairs?status=timeout" | python -m json.tool
```

预期约 0.6 s 后：`status = "timeout"`、`missing = "follow"`；两路 captured 各只有 1 帧 Sync。

```bash
# 4) 超时定稿后，模拟迟到的 UDP 重传：再发 3 个相同 Sync
DUP_HEX=$(python -c "import sys; sys.path.insert(0,'.'); from app.ptp import build_sync; print(build_sync(sequence_id=6303).hex())")
curl -sS -X POST http://127.0.0.1:8000/api/drill/send-hex \
  -H 'Content-Type: application/json' \
  -d "{\"frames_hex\":[\"$DUP_HEX\",\"$DUP_HEX\",\"$DUP_HEX\"],\"gap_ms\":60}"

sleep 1
# 5) 再查：结论不变、重复计数=3、每路仍只有 1 帧 Sync、全局 timeout 计数不增加
curl -sS "http://127.0.0.1:8000/api/pair?sequence_id=6303" | python -m json.tool
curl -sS http://127.0.0.1:8000/api/stats | python -m json.tool
```

反方向（只发 Follow_Up，缺 Sync；drop 策略孤儿不出口）由一键脚本 Act 3c/3d 覆盖
（seq=6304，超时后再发 2 个重复 Follow，断言 `missing=sync`、`follow_up_duplicates=2`、
两路零实收、`stats.timeout=2`）。演示结束把超时恢复为 2.0 s：

```bash
curl -sS -X PUT http://127.0.0.1:8000/api/config \
  -H 'Content-Type: application/json' \
  -d '{"pair_timeout_s":2.0,"timeout_action":"drop"}'
```

---

## 4. 实测记录（本轮最终代码，本机 Python 3.11 + fastapi 0.165 + 真实 UDP 环回）

- 自动化测试：`python -m unittest discover -s tests` → **22/22 OK**
  （编解码 8 + 引擎 14；`test_09~14` 为本轮新增去重/出口兜底回归；最终代码连续 4 轮全绿）。
- 三步演示脚本：`python scripts/demo_retransmit.py` → **35/35 断言通过**（退出码 0，连跑 2 轮），
  报告 `data/demo-duplicates-report.json`（2026-12-02 21:35 最终轮）。关键实测：
  - Act 1（seq=6101，原修正 4321 ns，Sync/Follow 各 3 帧）：
    去重计数 `sync_duplicates=2 / follow_up_duplicates=2`，状态始终 paired；
    A 路驻留 0.308283 ms → Follow 新修正 **312,604 ns**（=4321+308,283），下游实收一致；
    B 路驻留 0.450271 ms → **454,592 ns**（=4321+450,271），下游一致；两路出口计数 1/1。
  - Act 2（seq=6202，hold B 约 0.72 s，暂缓期另经 send-hex 补 1 对副本）：
    暂缓期 B 零实收、`sync_egress_wall=null`、重复计数 3/3、B 队列深度 ≤1；
    恢复后 B 实收恰 `[Sync, Follow_Up]`，B 驻留 **722.63204 ms** → 新修正
    **722,632,140 ns**（=100+722,632,040）；A 驻留 0.307933 ms 不受影响；
    两路 `sync_sent/follow_sent` 均为 1/1。
  - Act 3（seq=6303/6304，超时 0.6 s）：Sync-only → `timeout/missing=follow`，
    超时后 3 个重复 Sync 全部计数（`sync_duplicates=3`）但结论不变、每路仍 1 帧 Sync、
    `stats.timeout=1`；Follow-only → `timeout/missing=sync`，2 个重复 Follow 被去重
    （`follow_up_duplicates=2`）、drop 策略孤儿零出口；最终 `stats.timeout=2`、
    `late_after_timeout=0`（重复帧走首帧去重分支，不计迟到）。
- 端到端核验 `python scripts/run_scenarios.py` → **51/51 断言通过、退出码 0**
  （原 35 项 + 新增 S6 重传去重 16 项；最终报告 `data/verify-report-dedup-final.json`）。
  S6 实测（seq=2606）：去重 2/2、首修正 4321 ns 保留，A 驻留 0.325813 ms→新修正 330,134 ns、
  B 驻留 0.485542 ms→489,863 ns，均与下游实收一致；S6b（seq=2607）超时后 3 个重复 Sync
  被计数且 `stats.timeout=1`。S5 外部 `scripts/ptp_drill.py` 子进程真实 UDP 路径仍通过。
- 外部客户端重传抽查：`ptp_drill.py --seq 4401 --correction-ns 888 --sync-extra 2 --follow-extra 2`
  发出 6 帧，API 显示去重 2/2、首修正 888 ns 保留，两路实收各 1 Sync + 1 Follow，
  修正链 202,731 / 277,253 ns 与驻留精确相符（888+201,843=202,731；888+276,365=277,253）。
- 编排校验：Docker Compose v2.29.7 独立二进制 `docker-compose config --quiet` 对默认及
  `drill / test / demo` 三个 profile 均校验通过（解析服务分别为 ptp-tc(+各 profile 服务)）。
- HTTP 面：`GET /docs` 200（Swagger），`/openapi.json` 列出 **20 个路径**
  （新增 `POST /api/drill/retransmit`，Schema `RetransmitRequest`）；
  仪表盘 `/` 200 且含⑤号重传按钮；全部核验期间服务日志无 traceback、无 HTTP 5xx。

> 注：本沙箱无 Docker daemon（与首次交付时相同），未能实际 `docker compose up` 构建/启动容器；
> 已用与 Dockerfile CMD 相同的 uvicorn 入口（Python 3.11 + fastapi 0.165）在本机实跑全部场景。
> 容器内复跑命令见 `DELIVERY.md` 第 5 节与本手册第 5 节。

## 5. Docker Compose 一键复跑

```bash
cd /workspace
docker compose up --build                       # 启动 ptp-tc (:8000 / :3190udp / :3301-3302udp)
# 另开终端:
docker compose --profile demo run --rm dup-demo   # 三步演示 35 项断言 -> ./data/demo-duplicates-report.json
docker compose --profile drill run --rm drill      # 全量场景 51 项断言 -> ./data/verify-report.json
docker compose --profile test run --rm test       # 22 个 unittest(8 编解码 + 14 引擎)
```
