"""引擎级测试: 真实 asyncio UDP 环回 + 两路队列/配对/暂缓/延迟/超时。

所有端口由内核分配(端口 0), 不依赖 Docker 或外部服务。
"""

from __future__ import annotations

import asyncio
import socket
import time
import unittest

from app.config import PathConfig, Settings
from app.engine import OutItem, TransparentClock
from app.ptp import PairKey, build_follow_up, build_sync


def make_settings(pair_timeout_s: float = 0.5) -> Settings:
    return Settings(
        http_host="127.0.0.1",
        http_port=0,
        ingress_bind="127.0.0.1",
        ingress_port=0,
        ingress_target_host="127.0.0.1",
        pair_timeout_s=pair_timeout_s,
        timeout_action="drop",
        event_log_path="",
        captured_per_path=300,
        pairs_keep=500,
        paths=(
            PathConfig("path-a", "A路", "127.0.0.1", 0, 0),
            PathConfig("path-b", "B路", "127.0.0.1", 0, 0),
        ),
    )


async def wait_until(pred, timeout: float = 6.0, interval: float = 0.02) -> bool:
    end = time.monotonic() + timeout
    while time.monotonic() < end:
        if pred():
            return True
        await asyncio.sleep(interval)
    return pred()


class EngineTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self) -> None:
        self.settings = make_settings()
        self.engine = TransparentClock(self.settings)
        await self.engine.start()
        self.clock = "020000fffe000001"
        self.key = lambda seq: PairKey(0, self.clock, 1, seq)  # noqa: E731

    async def asyncTearDown(self) -> None:
        await self.engine.stop()

    def _rec(self, seq: int):
        return self.engine.store.get_pair(self.key(seq))

    async def _wait_status(self, seq: int, status: str, timeout: float = 6.0):
        def pred() -> bool:
            rec = self._rec(seq)
            return rec is not None and rec.status == status
        ok = await wait_until(pred, timeout=timeout)
        rec = self._rec(seq)
        self.assertTrue(ok, f"seq={seq} 等待状态 {status} 超时, 当前={rec.status if rec else None}")
        return rec

    async def _wait_paired(self, seq: int, timeout: float = 6.0):
        return await self._wait_status(seq, "paired", timeout=timeout)

    async def _wait_caps(self, path_id: str, seq: int, types: list[str], timeout: float = 6.0):
        def pred() -> bool:
            caps = list(reversed(self.engine.store.list_captured(path_id, sequence_id=seq)))
            return [c.message_type for c in caps] == types
        self.assertTrue(await wait_until(pred, timeout),
                        f"{path_id} seq={seq} 实收未达 {types}: "
                        f"{[c.message_type for c in self.engine.store.list_captured(path_id, sequence_id=seq)]}")
        return list(reversed(self.engine.store.list_captured(path_id, sequence_id=seq)))

    # ------------------------------------------------------------------ tests
    async def test_01_sync_first_correction_chain(self) -> None:
        seq = 1001
        await self.engine.inject_burst(sequence_id=seq, gap_ms=10, correction_ns=2500.0)
        rec = await self._wait_paired(seq)
        self.assertEqual(rec.order, "sync-first")
        for pid in ("path-a", "path-b"):
            caps = await self._wait_caps(pid, seq, ["Sync", "Follow_Up"])
            pr = rec.paths[pid]
            self.assertIsNotNone(pr.residence_ns)
            self.assertLess(pr.residence_ns, 100_000_000)  # 无人工延迟 < 100ms
            # 新修正 = 原修正 + 驻留(定点 raw 精确关系)
            self.assertEqual(pr.correction_after_raw,
                             pr.correction_before_raw + pr.residence_ns * 65536)
            # 下游实测 Follow 修正值与引擎核算一致
            follow_cap = [c for c in caps if c.message_type == "Follow_Up"][0]
            self.assertAlmostEqual(follow_cap.correction_ns, pr.correction_after_ns, places=3)
            self.assertAlmostEqual(follow_cap.correction_ns, 2500.0 + pr.residence_ns, places=3)

    async def test_02_follow_first_reorder(self) -> None:
        seq = 1002
        await self.engine.inject_burst(order="follow-first", gap_ms=25, sequence_id=seq)
        rec = await self._wait_paired(seq)
        self.assertEqual(rec.order, "follow-first")
        kinds = {e.kind for e in self.engine.store.events}
        self.assertIn("follow-buffered", kinds)
        for pid in ("path-a", "path-b"):
            caps = await self._wait_caps(pid, seq, ["Sync", "Follow_Up"])
            self.assertEqual([c.message_type for c in caps], ["Sync", "Follow_Up"])
            pr = rec.paths[pid]
            self.assertTrue(pr.follow_forwarded)
            self.assertGreater(pr.correction_after_ns, 0.0)  # 驻留已补入

    async def test_03_sync_only_timeout_records_missing_follow(self) -> None:
        seq = 1003
        await self.engine.inject_single("sync", sequence_id=seq)
        rec = await self._wait_status(seq, "timeout", timeout=4.0)
        self.assertEqual(rec.missing, "follow")
        for pid in ("path-a", "path-b"):
            caps = await self._wait_caps(pid, seq, ["Sync"], timeout=3.0)
            self.assertEqual(len(caps), 1)

    async def test_04_follow_only_timeout_drops_orphan(self) -> None:
        seq = 1004
        await self.engine.inject_single("follow", sequence_id=seq, correction_ns=777.0)
        rec = await self._wait_status(seq, "timeout", timeout=4.0)
        self.assertEqual(rec.missing, "sync")
        await asyncio.sleep(0.2)
        for pid in ("path-a", "path-b"):
            self.assertEqual(self.engine.store.list_captured(pid, sequence_id=seq), [])
            self.assertFalse(rec.paths[pid].follow_forwarded)

    async def test_05_hold_one_path_other_keeps_forwarding(self) -> None:
        seq = 1005
        self.engine.set_held("path-b", True)
        await asyncio.sleep(0.1)
        await self.engine.inject_burst(sequence_id=seq, gap_ms=10)
        rec = await self._wait_paired(seq)
        # A 路照常收齐
        caps_a = await self._wait_caps("path-a", seq, ["Sync", "Follow_Up"])
        self.assertEqual(len(caps_a), 2)
        # B 路持续暂缓约 0.35s: 零实收且 Sync 未出口
        await asyncio.sleep(0.35)
        self.assertEqual(self.engine.store.list_captured("path-b", sequence_id=seq), [])
        self.assertIsNone(rec.paths["path-b"].sync_egress_perf_ns)
        self.assertIsNotNone(rec.paths["path-a"].residence_ns)
        self.assertLess(rec.paths["path-a"].residence_ns, 100_000_000)
        # 恢复后 B 补出, 驻留包含暂缓时长
        self.engine.set_held("path-b", False)
        caps_b = await self._wait_caps("path-b", seq, ["Sync", "Follow_Up"], timeout=6.0)
        self.assertEqual([c.message_type for c in caps_b], ["Sync", "Follow_Up"])
        self.assertGreaterEqual(rec.paths["path-b"].residence_ns, 250_000_000)
        self.engine.set_held("path-b", False)

    async def test_06_single_port_delay_is_counted_in_residence(self) -> None:
        seq = 1006
        self.engine.set_delay_ms("path-a", 80)
        try:
            await self.engine.inject_burst(sequence_id=seq, gap_ms=10)
            rec = await self._wait_paired(seq)
            await self._wait_caps("path-a", seq, ["Sync", "Follow_Up"])
            await self._wait_caps("path-b", seq, ["Sync", "Follow_Up"])
            pa = rec.paths["path-a"]
            pb = rec.paths["path-b"]
            self.assertGreaterEqual(pa.residence_ns, 70_000_000)
            self.assertLess(pa.residence_ns, 500_000_000)
            self.assertLess(pb.residence_ns, 150_000_000)
            self.assertGreater(pa.residence_ns - pb.residence_ns, 50_000_000)
        finally:
            self.engine.set_delay_ms("path-a", 0)

    async def test_07_external_udp_socket_ingress(self) -> None:
        """用测试侧独立 UDP socket 直接打引擎入站口(跨 socket 真实 UDP)。"""
        seq = 1007
        addr = self.engine._ingress_addr
        self.assertIsNotNone(addr)
        sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        try:
            sock.sendto(build_sync(sequence_id=seq), addr)
            await asyncio.sleep(0.05)
            sock.sendto(build_follow_up(sequence_id=seq, correction_ns=12.0), addr)
        finally:
            sock.close()
        rec = await self._wait_paired(seq)
        self.assertEqual(rec.order, "sync-first")
        for pid in ("path-a", "path-b"):
            await self._wait_caps(pid, seq, ["Sync", "Follow_Up"])

    async def test_08_reset_clears_runtime(self) -> None:
        seq = 1008
        await self.engine.inject_burst(sequence_id=seq)
        await self._wait_paired(seq)
        self.engine.reset_runtime()
        self.assertEqual(len(self.engine.store.pairs), 0)
        for pid in ("path-a", "path-b"):
            self.assertEqual(len(self.engine.store.captured[pid]), 0)
        self.assertEqual(self.engine.store.stats["paired"], 0)
        # reset 后仍可继续服务
        seq2 = 1009
        await self.engine.inject_burst(sequence_id=seq2)
        await self._wait_paired(seq2)

    # ------------------------------------------------- UDP 重传去重(本轮修复)
    async def _raw_sock(self) -> socket.socket:
        return socket.socket(socket.AF_INET, socket.SOCK_DGRAM)

    async def test_09_duplicate_sync_and_follow_accepted_once(self) -> None:
        """同键同序号的重复 Sync/Follow_Up(含改写了 correction/时间戳的副本)只接受首帧。"""
        seq = 9001
        addr = self.engine._ingress_addr
        sock = await self._raw_sock()
        try:
            sync_first = build_sync(sequence_id=seq)
            follow_first = build_follow_up(sequence_id=seq, correction_ns=4321.0)
            # 重传副本故意携带不同字段, 验证首帧值不会被改写
            sync_dup = build_sync(sequence_id=seq, origin_nanos=999_999_999)
            follow_dup = build_follow_up(sequence_id=seq, correction_ns=9999.0)
            sock.sendto(sync_first, addr)
            await asyncio.sleep(0.03)
            sock.sendto(sync_dup, addr)  # 重复 Sync: 到达时 awaiting-follow
            await asyncio.sleep(0.03)
            sock.sendto(follow_first, addr)  # 首 Follow -> 配对
            await asyncio.sleep(0.03)
            sock.sendto(follow_dup, addr)  # 重复 Follow: 到达时已 paired
            await asyncio.sleep(0.03)
            sock.sendto(follow_dup, addr)  # 再一个重复 Follow
            await asyncio.sleep(0.2)
        finally:
            sock.close()

        rec = await self._wait_paired(seq)
        self.assertEqual(rec.order, "sync-first")
        self.assertEqual(rec.sync_seen and rec.follow_seen, True)
        self.assertEqual(rec.sync_duplicates, 1)
        self.assertEqual(rec.follow_duplicates, 2)
        # 首次时间戳/修正值保持首帧
        self.assertEqual(rec.sync_summary["origin_nanos"], 0)
        self.assertAlmostEqual(rec.follow_summary["correction_ns"], 4321.0, places=6)
        self.assertEqual(rec.follow_msg.correction_raw, 4321 * 65536)
        self.assertEqual(self.engine.store.stats["duplicate_sync"], 1)
        self.assertEqual(self.engine.store.stats["duplicate_follow_up"], 2)

        for pid in ("path-a", "path-b"):
            caps = await self._wait_caps(pid, seq, ["Sync", "Follow_Up"])
            self.assertEqual(len(caps), 2)  # 每路每类型恰好一份
            rt = self.engine.paths[pid]
            self.assertEqual(rt.sync_sent, 1)
            self.assertEqual(rt.follow_sent, 1)
            pr = rec.paths[pid]
            self.assertTrue(pr.sync_forwarded and pr.follow_forwarded)
            # 首个 Follow 的原修正 + 首个 Sync 的驻留(精确定点关系)
            self.assertEqual(pr.correction_before_raw, 4321 * 65536)
            self.assertEqual(pr.correction_after_raw,
                             pr.correction_before_raw + pr.residence_ns * 65536)
            follow_cap = [c for c in caps if c.message_type == "Follow_Up"][0]
            self.assertAlmostEqual(follow_cap.correction_ns, 4321.0 + pr.residence_ns, places=3)

        # 跨过看门狗周期(测试超时 0.5s): 重复帧没有重-arm/重开, 仍是 paired 且无超时计数
        await asyncio.sleep(0.7)
        self.assertEqual(self._rec(seq).status, "paired")
        self.assertEqual(self.engine.store.stats["timeout"], 0)

    async def test_10_duplicates_during_hold_do_not_requeue(self) -> None:
        """一路暂缓期间到达的重复帧不得再次排队; 恢复后该路仍只补出一份 Sync/Follow。"""
        seq = 9002
        self.engine.set_held("path-b", True)
        await asyncio.sleep(0.1)
        res = await self.engine.inject_retransmit(
            sequence_id=seq, correction_ns=100.0, sync_extra=2, follow_extra=2,
            first_gap_ms=20.0, repeat_gap_ms=20.0,
        )
        self.assertEqual((res["sync_frames_sent"], res["follow_frames_sent"]), (3, 3))
        rec = await self._wait_paired(seq)
        caps_a = await self._wait_caps("path-a", seq, ["Sync", "Follow_Up"])
        self.assertEqual(len(caps_a), 2)

        # 暂缓窗口中段再用独立 socket 打一对重复副本
        sock = await self._raw_sock()
        try:
            sock.sendto(build_sync(sequence_id=seq), self.engine._ingress_addr)
            await asyncio.sleep(0.05)
            sock.sendto(build_follow_up(sequence_id=seq, correction_ns=100.0),
                        self.engine._ingress_addr)
            await asyncio.sleep(0.55)
        finally:
            sock.close()

        # B 路暂缓期间零实收、Sync 未出口; 去重计数包含脚本副本 + 临时副本
        self.assertEqual(self.engine.store.list_captured("path-b", sequence_id=seq), [])
        self.assertIsNone(rec.paths["path-b"].sync_egress_perf_ns)
        self.assertEqual(rec.sync_duplicates, 3)
        self.assertEqual(rec.follow_duplicates, 3)
        # B 队列里至多压着配对时排的那一个 Follow(Sync 项已被 worker 取走停在闸前)
        self.assertLessEqual(self.engine.paths["path-b"].queue.qsize(), 1)

        self.engine.set_held("path-b", False)
        caps_b = await self._wait_caps("path-b", seq, ["Sync", "Follow_Up"], timeout=6.0)
        self.assertEqual([c.message_type for c in caps_b], ["Sync", "Follow_Up"])
        self.assertEqual(len(caps_b), 2)
        # 每路实际出口计数都恰好 1/1(本测试引擎只注入这一个键)
        for pid in ("path-a", "path-b"):
            self.assertEqual(self.engine.paths[pid].sync_sent, 1, pid)
            self.assertEqual(self.engine.paths[pid].follow_sent, 1, pid)
        # B 的首个 Sync 驻留如实包含整段暂缓(>=400ms)
        self.assertGreaterEqual(rec.paths["path-b"].residence_ns, 400_000_000)
        self.engine.set_held("path-b", False)

    async def test_11_duplicate_sync_after_timeout_keeps_verdict_stable(self) -> None:
        """仅 Sync 超时(missing=follow)后到达的 Sync 重传: 状态/计数/实收全部稳定。"""
        seq = 9003
        sock = await self._raw_sock()
        try:
            sync_frame = build_sync(sequence_id=seq)
            sock.sendto(sync_frame, self.engine._ingress_addr)
            rec = await self._wait_status(seq, "timeout", timeout=4.0)
            self.assertEqual(rec.missing, "follow")
            timeout_count = self.engine.store.stats["timeout"]

            for _ in range(3):  # 超时后的 UDP 重传
                sock.sendto(sync_frame, self.engine._ingress_addr)
                await asyncio.sleep(0.05)
            await asyncio.sleep(0.4)
        finally:
            sock.close()

        rec = self._rec(seq)
        self.assertEqual(rec.status, "timeout")
        self.assertEqual(rec.missing, "follow")
        self.assertEqual(rec.sync_duplicates, 3)
        self.assertEqual(self.engine.store.stats["timeout"], timeout_count)  # 看门狗未重开/重复计数
        for pid in ("path-a", "path-b"):
            caps = await self._wait_caps(pid, seq, ["Sync"], timeout=3.0)
            self.assertEqual(len(caps), 1)
            self.assertEqual(self.engine.paths[pid].sync_sent, 1)
            self.assertEqual(self.engine.paths[pid].follow_sent, 0)

    async def test_12_duplicate_follow_after_orphan_timeout_stable(self) -> None:
        """仅 Follow_Up 超时(missing=sync, drop 策略)后重传 Follow: 仍超时且零出口。"""
        seq = 9004
        await self.engine.inject_single("follow", sequence_id=seq, correction_ns=555.0)
        rec = await self._wait_status(seq, "timeout", timeout=4.0)
        self.assertEqual(rec.missing, "sync")

        sock = await self._raw_sock()
        try:
            follow_frame = build_follow_up(sequence_id=seq, correction_ns=555.0)
            for _ in range(2):
                sock.sendto(follow_frame, self.engine._ingress_addr)
                await asyncio.sleep(0.05)
            await asyncio.sleep(0.3)
        finally:
            sock.close()

        rec = self._rec(seq)
        self.assertEqual(rec.status, "timeout")
        self.assertEqual(rec.missing, "sync")
        self.assertEqual(rec.follow_duplicates, 2)
        self.assertEqual(self.engine.store.stats["timeout"], 1)
        for pid in ("path-a", "path-b"):
            self.assertEqual(self.engine.store.list_captured(pid, sequence_id=seq), [])
            self.assertFalse(rec.paths[pid].follow_forwarded)
            self.assertEqual(self.engine.paths[pid].follow_sent, 0)

    async def test_13_forward_raw_timeout_duplicate_follow_sent_once(self) -> None:
        """forward-raw 策略: 超时看门狗原样转发孤儿 Follow; 其重复副本不得触发第二份转发。"""
        seq = 9005
        self.engine.settings.timeout_action = "forward-raw"
        try:
            sock = await self._raw_sock()
            follow_frame = build_follow_up(sequence_id=seq, correction_ns=321.0)
            try:
                sock.sendto(follow_frame, self.engine._ingress_addr)
                await asyncio.sleep(0.05)
                sock.sendto(follow_frame, self.engine._ingress_addr)  # 重复 Follow(awaiting-sync 态)
                rec = await self._wait_status(seq, "timeout", timeout=4.0)
                self.assertEqual(rec.missing, "sync")
                await asyncio.sleep(0.3)
            finally:
                sock.close()

            rec = self._rec(seq)
            self.assertEqual(rec.follow_duplicates, 1)
            self.assertEqual(self.engine.store.stats["timeout"], 1)
            for pid in ("path-a", "path-b"):
                caps = await self._wait_caps(pid, seq, ["Follow_Up"], timeout=4.0)
                self.assertEqual(len(caps), 1)  # 看门狗只原样转发一份
                self.assertAlmostEqual(caps[0].correction_ns, 321.0, places=6)  # 未加驻留/未改写
                self.assertEqual(self.engine.paths[pid].follow_sent, 1)
                self.assertTrue(rec.paths[pid].follow_forwarded)
        finally:
            self.engine.settings.timeout_action = "drop"

    async def test_14_egress_guard_blocks_duplicate_queue_items(self) -> None:
        """出口兜底: 即便重复 OutItem 绕过入站去重进入某路队列, worker 也只发一份。"""
        seq = 9006
        await self.engine.inject_burst(sequence_id=seq, gap_ms=10, correction_ns=100.0)
        await self._wait_paired(seq)
        caps = await self._wait_caps("path-a", seq, ["Sync", "Follow_Up"])
        self.assertEqual(len(caps), 2)

        rt = self.engine.paths["path-a"]
        key_str = str(self.key(seq))
        before_sync, before_follow = rt.sync_sent, rt.follow_sent
        # 直接向 A 路队列塞同键的重复 Sync/Follow 项(模拟任何上游遗漏)
        self.engine._enqueue(rt, OutItem("sync", key_str, build_sync(sequence_id=seq), recv_perf_ns=1))
        self.engine._enqueue(
            rt,
            OutItem("follow", key_str, build_follow_up(sequence_id=seq, correction_ns=100.0),
                    base_correction_raw=100 * 65536),
        )
        await asyncio.sleep(0.6)

        self.assertEqual(rt.sync_sent, before_sync)
        self.assertEqual(rt.follow_sent, before_follow)
        caps_after = self.engine.store.list_captured("path-a", sequence_id=seq)
        self.assertEqual(len(caps_after), 2)  # 下游实收仍只有首帧两帧
        self.assertGreaterEqual(self.engine.store.stats["egress_dup_suppressed"], 2)


if __name__ == "__main__":
    unittest.main(verbosity=2)
