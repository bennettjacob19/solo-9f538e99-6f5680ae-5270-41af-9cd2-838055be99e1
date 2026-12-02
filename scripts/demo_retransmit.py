#!/usr/bin/env python3
"""重复 Sync/Follow_Up · 暂缓恢复 · 超时查询 —— 三步演示核验脚本。

对正在运行的 PTP TC 演练台(FastAPI, 见 app/api.py 的 /docs)执行三个演示幕并断言:

  Act 1 重复帧去重 : POST /api/drill/retransmit 注入 Sync×3 + Follow_Up×3
                     (每种含 2 个 UDP 重传副本, 分别落在等待/已配对状态)
                     -> /api/pair 计数 sync_duplicates=2/follow_up_duplicates=2,
                        状态始终 paired, 首次 correction=4321ns 不被改写,
                        两路 captured 每路恰好 [Sync, Follow_Up] 各一帧,
                        修正链 = 首个 Follow 原修正 + 首个 Sync 驻留。
  Act 2 暂缓+重传  : hold path-b 后再注入重传对, 并在暂缓期间用 /api/drill/send-hex
                     补打重复副本 -> B 零实收; resume 后 B 恰好补出 1 Sync+1 Follow,
                     驻留包含暂缓时长; 两路出口计数均为 1/1(每路只发一份)。
  Act 3 超时查询   : 0.6s 超时下只发 Sync -> timeout/missing=follow; 超时后用 send-hex
                     发 3 个重复 Sync -> 状态/缺失结论稳定, sync_duplicates=3,
                     每路仍只有 1 帧 Sync, stats.timeout 不重复计数;
                     再做 follow-only 超时 + 重复 Follow 方向。

只用标准库 + app.ptp 编解码(构造 HEX); 输出人类可读 transcript + JSON 报告; 任一断言失败退出码 1。

用法:
  python scripts/demo_retransmit.py --base-url http://127.0.0.1:8000 \
      --report data/demo-duplicates-report.json
  # Docker Compose:
  docker compose --profile demo run --rm dup-demo
"""

from __future__ import annotations

import argparse
import json
import sys
import time
import urllib.error
import urllib.request
from pathlib import Path
from typing import Any, Callable, Optional

REPO_ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(REPO_ROOT))

from app.ptp import build_follow_up, build_sync  # noqa: E402


class DemoRunner:
    def __init__(self, base_url: str, report_path: Path):
        self.base_url = base_url.rstrip("/")
        self.report_path = report_path
        self.checks: list[dict[str, Any]] = []
        self.acts: dict[str, Any] = {}

    # ------------------------------------------------------------ http
    def request(self, method: str, path: str, body: Optional[dict] = None, timeout: float = 15) -> Any:
        url = self.base_url + path
        data = None
        headers = {"Accept": "application/json"}
        if body is not None:
            data = json.dumps(body).encode("utf-8")
            headers["Content-Type"] = "application/json"
        req = urllib.request.Request(url, data=data, headers=headers, method=method)
        try:
            with urllib.request.urlopen(req, timeout=timeout) as resp:
                return json.loads(resp.read().decode("utf-8"))
        except urllib.error.HTTPError as exc:
            detail = exc.read().decode("utf-8", "replace")
            raise RuntimeError(f"HTTP {exc.code} {method} {path}: {detail[:500]}") from exc

    def get(self, path: str) -> Any:
        return self.request("GET", path)

    def post(self, path: str, body: Optional[dict] = None) -> Any:
        return self.request("POST", path, body if body is not None else {})

    def put(self, path: str, body: dict) -> Any:
        return self.request("PUT", path, body)

    # ------------------------------------------------------------ helpers
    def check(self, name: str, ok: bool, detail: str = "", **metrics: Any) -> bool:
        rec = {"name": name, "ok": bool(ok), "detail": detail, "metrics": metrics}
        self.checks.append(rec)
        print(f"  [{'PASS' if ok else 'FAIL'}] {name}" + (f" -- {detail}" if detail else ""))
        return bool(ok)

    def wait_until(self, pred: Callable[[], bool], timeout: float = 10.0, interval: float = 0.1) -> bool:
        end = time.monotonic() + timeout
        while time.monotonic() < end:
            try:
                if pred():
                    return True
            except Exception:
                pass
            time.sleep(interval)
        try:
            return pred()
        except Exception:
            return False

    def wait_health(self, timeout: float = 30.0) -> bool:
        end = time.monotonic() + timeout
        while time.monotonic() < end:
            try:
                if self.get("/healthz").get("status") == "ok":
                    return True
            except Exception:
                time.sleep(0.5)
        return False

    def pair(self, seq: int) -> Optional[dict]:
        try:
            return self.get(f"/api/pair?domain=0&source_clock_id=020000fffe000001&source_port=1&sequence_id={seq}")
        except RuntimeError:
            return None

    def wait_pair(self, seq: int, status: Optional[str] = None, timeout: float = 10.0) -> dict:
        def pred() -> bool:
            rec = self.pair(seq)
            return rec is not None and (status is None or rec.get("status") == status)
        if not self.wait_until(pred, timeout=timeout):
            rec = self.pair(seq)
            raise RuntimeError(f"seq={seq} 等待状态 {status} 超时, 当前={rec.get('status') if rec else None}")
        return self.pair(seq)  # type: ignore[return-value]

    def wait_settled(self, seq: int, timeout: float = 12.0) -> dict:
        def pred() -> bool:
            rec = self.pair(seq)
            if rec is None:
                return False
            if rec.get("status") == "timeout":
                return True
            return bool(rec["paths"]) and all(p.get("follow_forwarded") for p in rec["paths"])
        self.wait_until(pred, timeout=timeout, interval=0.1)
        rec = self.pair(seq)
        if rec is None:
            raise RuntimeError(f"配对记录 seq={seq} 不存在")
        return rec

    def captured(self, path_id: str, seq: int) -> list[dict]:
        r = self.get(f"/api/paths/{path_id}/captured?limit=500&sequence_id={seq}")
        return list(reversed(r["packets"]))  # 时间正序

    def wait_captured_types(self, path_id: str, seq: int, types: list[str], timeout: float = 10.0) -> list[dict]:
        def pred() -> bool:
            return [c["message_type"] for c in self.captured(path_id, seq)] == types
        if not self.wait_until(pred, timeout=timeout):
            caps = self.captured(path_id, seq)
            raise RuntimeError(f"{path_id} seq={seq} 实收 {[c['message_type'] for c in caps]} != {types}")
        return self.captured(path_id, seq)

    @staticmethod
    def path_result(pair_rec: dict, path_id: str) -> dict:
        for p in pair_rec["paths"]:
            if p["path_id"] == path_id:
                return p
        raise KeyError(path_id)

    def path_counters(self) -> dict[str, dict]:
        return {p["path_id"]: p for p in self.get("/api/paths")["paths"]}

    def reset_controls(self, timeout_s: float = 2.0, action: str = "drop") -> None:
        self.post("/api/reset")
        self.put("/api/config", {"pair_timeout_s": timeout_s, "timeout_action": action})
        self.post("/api/paths/path-a/control", {"held": False, "delay_ms": 0})
        self.post("/api/paths/path-b/control", {"held": False, "delay_ms": 0})
        time.sleep(0.25)

    # ------------------------------------------------------------ acts
    def act1_duplicates(self) -> dict:
        print("\n== Act 1: 重复 Sync/Follow_Up 首帧去重(等待态 + 已配对态) ==")
        self.reset_controls(timeout_s=2.0)
        seq = 6101
        resp = self.post("/api/drill/retransmit", {
            "sequence_id": seq, "correction_ns": 4321.0,
            "sync_extra": 2, "follow_extra": 2,
            "first_gap_ms": 40, "repeat_gap_ms": 25,
        })
        plan = resp["retransmit"]
        self.check("A1 注入计划为 Sync×3 / Follow×3(各含 2 重传副本)",
                   plan["sync_frames_sent"] == 3 and plan["follow_frames_sent"] == 3,
                   f"sync={plan['sync_frames_sent']}, follow={plan['follow_frames_sent']}")

        rec = self.wait_pair(seq, status="paired", timeout=10)
        rec = self.wait_settled(seq)
        self.check("A1 配对状态稳定为 paired / order=sync-first",
                   rec["status"] == "paired" and rec["order"] == "sync-first",
                   f"status={rec['status']}, order={rec['order']}")
        self.check("A1 去重计数 sync_duplicates=2 / follow_up_duplicates=2",
                   rec.get("sync_duplicates") == 2 and rec.get("follow_up_duplicates") == 2,
                   f"sync_dup={rec.get('sync_duplicates')}, follow_dup={rec.get('follow_up_duplicates')}")
        self.check("A1 首个 Follow 修正值 4321ns 未被重复帧改写",
                   abs((rec.get("follow_up") or {}).get("correction_ns", -1) - 4321.0) < 1e-6,
                   f"first_follow_correction={rec['follow_up']['correction_ns']}ns")

        counters = self.path_counters()
        for pid in ("path-a", "path-b"):
            caps = self.wait_captured_types(pid, seq, ["Sync", "Follow_Up"], timeout=10)
            self.check(f"A1 {pid} 下游每类型恰好实收 1 帧(共 2)", len(caps) == 2,
                       f"实收={[c['message_type'] for c in caps]}")
            pr = self.path_result(rec, pid)
            self.check(f"A1 {pid} 记录 sync/follow 均只转发一份",
                       pr.get("sync_forwarded") is True and pr.get("follow_forwarded") is True
                       and counters[pid]["sync_sent"] == 1 and counters[pid]["follow_sent"] == 1,
                       f"sync_sent={counters[pid]['sync_sent']}, follow_sent={counters[pid]['follow_sent']}")
            chain_ok = (
                pr.get("residence_ns") is not None
                and abs((pr["correction_after_ns"] - pr["correction_before_ns"]) - pr["residence_ns"]) < 0.01
            )
            cap_follow = [c for c in caps if c["message_type"] == "Follow_Up"][0]
            cap_ok = abs(cap_follow["correction_ns"] - pr["correction_after_ns"]) < 0.01
            self.check(f"A1 {pid} 首个 Follow 按首个 Sync 驻留补偿且与实收一致",
                       chain_ok and cap_ok,
                       f"residence={pr.get('residence_ms')}ms, before={pr.get('correction_before_ns')}ns, "
                       f"after={pr.get('correction_after_ns')}ns, captured={cap_follow['correction_ns']}ns")
        stats = self.get("/api/stats")["stats"]
        self.check("A1 全局去重计数 duplicate_sync=2 / duplicate_follow_up=2",
                   stats["duplicate_sync"] == 2 and stats["duplicate_follow_up"] == 2,
                   f"stats={stats['duplicate_sync']}/{stats['duplicate_follow_up']}")
        return {"seq": seq, "record": rec, "stats": stats}

    def act2_hold_resume_duplicates(self) -> dict:
        print("\n== Act 2: 暂缓 B 路期间注入重复帧, 恢复后每路仍只补一份 ==")
        self.reset_controls(timeout_s=2.0)
        seq = 6202
        self.post("/api/paths/path-b/hold", {"held": True})
        time.sleep(0.2)
        self.post("/api/drill/retransmit", {
            "sequence_id": seq, "correction_ns": 100.0,
            "sync_extra": 2, "follow_extra": 2,
            "first_gap_ms": 20, "repeat_gap_ms": 20,
        })
        rec = self.wait_pair(seq, status="paired", timeout=10)
        caps_a = self.wait_captured_types("path-a", seq, ["Sync", "Follow_Up"], timeout=8)
        self.check("A2 暂缓B期间 A路照常收齐 Sync+Follow(2帧)", len(caps_a) == 2,
                   f"A实收={[c['message_type'] for c in caps_a]}")

        # 暂缓窗口中段: 用原始 HEX 接口再补一对重复副本(真实 UDP 注入)
        sync_hex = build_sync(sequence_id=seq).hex()
        follow_hex = build_follow_up(sequence_id=seq, correction_ns=100.0).hex()
        self.post("/api/drill/send-hex", {"frames_hex": [sync_hex, follow_hex], "gap_ms": 50})
        time.sleep(0.55)

        rec_held = self.pair(seq)
        pb_held = self.path_result(rec_held, "path-b")
        self.check("A2 暂缓期间 B路下游零实收", self.captured("path-b", seq) == [],
                   f"B实收帧数={len(self.captured('path-b', seq))}")
        self.check("A2 暂缓期间 B 的 Sync 尚未出口", pb_held.get("sync_egress_wall") is None,
                   f"sync_egress_wall={pb_held.get('sync_egress_wall')}")
        self.check("A2 暂缓期间重复帧被去重(脚本2+HEX1 => sync_dup=3/follow_dup=3)",
                   rec_held.get("sync_duplicates") == 3 and rec_held.get("follow_up_duplicates") == 3,
                   f"sync_dup={rec_held.get('sync_duplicates')}, follow_dup={rec_held.get('follow_up_duplicates')}")
        queue_depth_b = self.path_counters()["path-b"]["queue_depth"]
        self.check("A2 B路队列未被重复帧灌爆(深度<=1, 仅配对的 Follow 待闸)",
                   queue_depth_b <= 1, f"queue_depth={queue_depth_b}")

        resume_t0 = time.monotonic()
        self.post("/api/paths/path-b/resume")
        caps_b = self.wait_captured_types("path-b", seq, ["Sync", "Follow_Up"], timeout=10)
        flush_s = time.monotonic() - resume_t0
        rec = self.wait_settled(seq)
        pb = self.path_result(rec, "path-b")
        pa = self.path_result(rec, "path-a")
        counters = self.path_counters()
        self.check("A2 恢复后 B路按先Sync后Follow补出且仅2帧",
                   [c["message_type"] for c in caps_b] == ["Sync", "Follow_Up"] and len(caps_b) == 2,
                   f"B实收={[c['message_type'] for c in caps_b]}, 恢复后等待={flush_s:.2f}s")
        self.check("A2 B路驻留如实包含暂缓时长(>=600ms)", (pb.get("residence_ms") or -1) >= 600.0,
                   f"B residence={pb.get('residence_ms')} ms")
        self.check("A2 A路驻留不受B暂缓影响(<200ms)", (pa.get("residence_ms") or 999) < 200.0,
                   f"A residence={pa.get('residence_ms')} ms")
        self.check("A2 两路出口计数均为 Sync=1/Follow=1(每路只发一份)",
                   counters["path-a"]["sync_sent"] == 1 and counters["path-a"]["follow_sent"] == 1
                   and counters["path-b"]["sync_sent"] == 1 and counters["path-b"]["follow_sent"] == 1,
                   f"A={counters['path-a']['sync_sent']}/{counters['path-a']['follow_sent']}, "
                   f"B={counters['path-b']['sync_sent']}/{counters['path-b']['follow_sent']}")
        self.check("A2 B路修正链完整(含暂缓驻留补偿)",
                   pb.get("correction_after_ns") is not None
                   and abs((pb["correction_after_ns"] - pb["correction_before_ns"]) - pb["residence_ns"]) < 0.01,
                   f"B before={pb.get('correction_before_ns')}ns, residence={pb.get('residence_ms')}ms, "
                   f"after={pb.get('correction_after_ns')}ns")
        self.post("/api/paths/path-b/hold", {"held": False})
        return {"seq": seq, "path_a_residence_ms": pa.get("residence_ms"),
                "path_b_residence_ms": pb.get("residence_ms"), "resume_flush_wait_s": round(flush_s, 3)}

    def act3_timeout_query(self) -> dict:
        print("\n== Act 3: 缺帧超时查询 + 超时后重传结论稳定 ==")
        self.put("/api/config", {"pair_timeout_s": 0.6, "timeout_action": "drop"})
        self.post("/api/reset")
        self.post("/api/paths/path-a/control", {"held": False, "delay_ms": 0})
        self.post("/api/paths/path-b/control", {"held": False, "delay_ms": 0})
        time.sleep(0.2)

        seq_s = 6303
        self.post("/api/drill/sync-only", {"sequence_id": seq_s})
        rec_s = self.wait_pair(seq_s, status="timeout", timeout=8)
        self.check("A3a 仅Sync -> timeout 且 missing=follow",
                   rec_s["status"] == "timeout" and rec_s["missing"] == "follow",
                   f"status={rec_s['status']}, missing={rec_s['missing']}")
        time.sleep(0.2)
        for pid in ("path-a", "path-b"):
            caps = self.captured(pid, seq_s)
            self.check(f"A3a {pid} 超时前 Sync 已出口且仅 1 帧、无 Follow",
                        [c["message_type"] for c in caps] == ["Sync"],
                        f"实收={[c['message_type'] for c in caps]}")

        # 超时之后到达的 3 个 Sync 重传副本(经 HEX 接口, 真实 UDP)
        dup_sync_hex = build_sync(sequence_id=seq_s).hex()
        self.post("/api/drill/send-hex", {"frames_hex": [dup_sync_hex] * 3, "gap_ms": 60})
        time.sleep(0.7)  # 跨过又一个超时周期, 证明没有看门狗重开/重复计数

        rec_s2 = self.pair(seq_s)
        self.check("A3b 超时后重传 Sync 不改变 timeout/missing 结论",
                   rec_s2["status"] == "timeout" and rec_s2["missing"] == "follow",
                   f"status={rec_s2['status']}, missing={rec_s2['missing']}")
        self.check("A3b 超时后 3 个重复 Sync 全部计入 sync_duplicates",
                   rec_s2.get("sync_duplicates") == 3, f"sync_duplicates={rec_s2.get('sync_duplicates')}")
        timeout_list = self.get("/api/pairs?status=timeout&limit=50")
        self.check("A3b GET /api/pairs?status=timeout 可查询到该超时键",
                   any(p["key"]["sequence_id"] == seq_s for p in timeout_list["pairs"]),
                   f"timeout 列表 {timeout_list['count']} 条")
        counters = self.path_counters()
        for pid in ("path-a", "path-b"):
            caps = self.captured(pid, seq_s)
            self.check(f"A3b {pid} 超时重传后仍只有 1 帧 Sync",
                       [c["message_type"] for c in caps] == ["Sync"]
                       and counters[pid]["sync_sent"] == 1 and counters[pid]["follow_sent"] == 0,
                       f"实收={[c['message_type'] for c in caps]}, "
                       f"counters sync/follow={counters[pid]['sync_sent']}/{counters[pid]['follow_sent']}")
        stats = self.get("/api/stats")["stats"]
        self.check("A3b stats.timeout 仅 1 次(看门狗未因重传重开)",
                   stats["timeout"] == 1 and stats["duplicate_sync"] == 3,
                   f"timeout={stats['timeout']}, duplicate_sync={stats['duplicate_sync']}")

        # 反方向: 仅 Follow_Up 超时 + 超时后重传 Follow
        seq_f = 6304
        self.post("/api/drill/follow-only", {"sequence_id": seq_f, "correction_ns": 777.0})
        rec_f = self.wait_pair(seq_f, status="timeout", timeout=8)
        self.check("A3c 仅Follow -> timeout 且 missing=sync",
                   rec_f["status"] == "timeout" and rec_f["missing"] == "sync",
                   f"status={rec_f['status']}, missing={rec_f['missing']}")
        dup_follow_hex = build_follow_up(sequence_id=seq_f, correction_ns=777.0).hex()
        self.post("/api/drill/send-hex", {"frames_hex": [dup_follow_hex] * 2, "gap_ms": 60})
        time.sleep(0.5)
        rec_f2 = self.pair(seq_f)
        self.check("A3d 超时后重复 Follow 被去重且孤儿仍零出口",
                   rec_f2["status"] == "timeout" and rec_f2.get("follow_up_duplicates") == 2,
                   f"status={rec_f2['status']}, follow_dup={rec_f2.get('follow_up_duplicates')}")
        for pid in ("path-a", "path-b"):
            caps = self.captured(pid, seq_f)
            pr = self.path_result(rec_f2, pid)
            self.check(f"A3d {pid} 孤儿 Follow(drop) 零实收且 follow_forwarded=false",
                       caps == [] and pr.get("follow_forwarded") is False,
                       f"实收={len(caps)}帧, note={pr.get('note')}")
        stats = self.get("/api/stats")["stats"]
        self.check("A3e 两个缺帧配对各超时一次 stats.timeout=2", stats["timeout"] == 2,
                   f"timeout={stats['timeout']}")

        self.put("/api/config", {"pair_timeout_s": 2.0, "timeout_action": "drop"})
        return {"sync_only_seq": seq_s, "follow_only_seq": seq_f,
                "sync_duplicates_after_timeout": rec_s2.get("sync_duplicates"),
                "follow_duplicates_after_timeout": rec_f2.get("follow_up_duplicates")}

    def write_report(self) -> None:
        self.report_path.parent.mkdir(parents=True, exist_ok=True)
        report = {
            "generated_at": time.strftime("%Y-%m-%dT%H:%M:%S%z"),
            "base_url": self.base_url,
            "demo": "duplicate-retransmission / hold-resume / timeout-query",
            "total_checks": len(self.checks),
            "passed": sum(1 for c in self.checks if c["ok"]),
            "failed": sum(1 for c in self.checks if not c["ok"]),
            "checks": self.checks,
            "acts": self.acts,
            "pairs_snapshot": self.get("/api/pairs?limit=20") if self.wait_health(timeout=3) else None,
        }
        self.report_path.write_text(json.dumps(report, ensure_ascii=False, indent=2), encoding="utf-8")
        print(f"\n报告已写入 {self.report_path}")

    def run(self) -> int:
        print(f"== 重复帧三步演示目标服务: {self.base_url} ==")
        if not self.wait_health():
            print("服务健康检查失败: 请先启动 uvicorn app.api:app --port 8000 或 docker compose up --build")
            return 2
        h = self.get("/healthz")
        print(f"   healthz ok, version={h.get('version') or self.get('/openapi.json').get('info', {}).get('version')}")
        try:
            self.acts["act1_duplicates"] = self.act1_duplicates()
            self.acts["act2_hold_resume"] = self.act2_hold_resume_duplicates()
            self.acts["act3_timeout_query"] = self.act3_timeout_query()
        except Exception as exc:
            print(f"\n演示脚本异常: {type(exc).__name__}: {exc}")
            self.write_report()
            return 2
        self.write_report()
        failed = [c for c in self.checks if not c["ok"]]
        print(f"\n== 演示汇总: {len(self.checks) - len(failed)}/{len(self.checks)} 项断言通过 ==")
        if failed:
            for c in failed:
                print(f"  FAIL: {c['name']} -- {c['detail']}")
            return 1
        print("三步演示全部通过: 重复帧只收首帧 / 暂缓恢复每路一份 / 超时结论稳定。")
        return 0


def main() -> int:
    ap = argparse.ArgumentParser(description="重复 Sync/Follow_Up、暂缓恢复、超时查询 三步演示核验")
    ap.add_argument("--base-url", default="http://127.0.0.1:8000",
                    help="FastAPI 演练台地址(默认 http://127.0.0.1:8000)")
    ap.add_argument("--report", default=str(REPO_ROOT / "data" / "demo-duplicates-report.json"),
                    help="JSON 报告输出路径")
    args = ap.parse_args()
    return DemoRunner(args.base_url.rstrip("/"), Path(args.report)).run()


if __name__ == "__main__":
    raise SystemExit(main())
