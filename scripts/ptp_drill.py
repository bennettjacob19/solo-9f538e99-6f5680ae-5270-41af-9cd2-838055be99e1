#!/usr/bin/env python3
"""独立 PTPv2 演练客户端(仅标准库 + app.ptp 编解码)。

以 GM 身份经真实 UDP 向透明时钟入站口发送 Sync / Follow_Up, 支持:
  * --order sync-first   正常顺序(默认)
  * --order follow-first 调换入包顺序(Follow_Up 先到)
  * --mode sync-only / follow-only  配对超时场景
  * --count N            连发 N 对, 序号递增
  * --sync-extra N / --follow-extra N  每类首帧后再发 N 个相同重传副本
    (模拟 UDP 重传; 用于核验 TC 按 键+报文类型 首帧去重)

示例:
  python scripts/ptp_drill.py --host 127.0.0.1 --port 3190 --order follow-first --gap-ms 80
  python scripts/ptp_drill.py --mode sync-only --seq 4242
  python scripts/ptp_drill.py --seq 4301 --sync-extra 2 --follow-extra 2 --repeat-gap-ms 25
  python scripts/ptp_drill.py --mode sync-only --seq 4302 --sync-extra 3   # 超时后重传亦可复现
"""

from __future__ import annotations

import argparse
import socket
import sys
import time
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from app.ptp import build_follow_up, build_sync, clock_id_from_hex  # noqa: E402


def parse_args() -> argparse.Namespace:
    p = argparse.ArgumentParser(description="PTPv2 双步 TC 演练 UDP 客户端")
    p.add_argument("--host", default="127.0.0.1", help="TC 入站地址(默认 127.0.0.1)")
    p.add_argument("--port", type=int, default=3190, help="TC 入站 UDP 端口(默认 3190)")
    p.add_argument("--mode", choices=["burst", "sync-only", "follow-only"], default="burst")
    p.add_argument("--order", choices=["sync-first", "follow-first"], default="sync-first")
    p.add_argument("--gap-ms", type=float, default=30.0, help="同对两帧间隔 ms")
    p.add_argument("--count", type=int, default=1, help="burst 模式发送对数")
    p.add_argument("--seq", type=int, default=None, help="起始序号(缺省按时间戳取 1000+)")
    p.add_argument("--domain", type=int, default=0)
    p.add_argument("--clock-id", default="020000fffe000001", help="GM ClockIdentity 16 hex")
    p.add_argument("--source-port", type=int, default=1)
    p.add_argument("--correction-ns", type=float, default=0.0, help="Follow_Up 原始修正值 ns")
    p.add_argument("--burst-gap-ms", type=float, default=200.0)
    p.add_argument("--sync-extra", type=int, default=0, help="每个 Sync 首帧后额外重传的相同副本数")
    p.add_argument("--follow-extra", type=int, default=0, help="每个 Follow_Up 首帧后额外重传的相同副本数")
    p.add_argument("--repeat-gap-ms", type=float, default=25.0, help="重传副本之间的间隔 ms")
    return p.parse_args()


def send(sock: socket.socket, frame: bytes, host: str, port: int, label: str, seq: int) -> None:
    sock.sendto(frame, (host, port))
    print(f"[send] {label:10s} seq={seq:5d} len={len(frame)} -> {host}:{port}")


def send_with_repeats(
    sock: socket.socket, frame: bytes, host: str, port: int, label: str, seq: int,
    extra: int, repeat_gap_ms: float,
) -> None:
    """发送首帧 + extra 个相同重传副本(真实 UDP, 模拟重传)。"""
    total = max(0, extra) + 1
    for copy in range(1, total + 1):
        tag = label if copy == 1 else f"{label}#dup{copy - 1}"
        send(sock, frame, host, port, tag, seq)
        if copy < total:
            time.sleep(max(0.0, repeat_gap_ms) / 1000.0)


def main() -> int:
    args = parse_args()
    clock = clock_id_from_hex(args.clock_id)
    base_seq = args.seq if args.seq is not None else (1000 + int(time.time()) % 9000)
    sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
    try:
        for i in range(max(1, args.count)):
            seq = (base_seq + i) & 0xFFFF
            sync = build_sync(domain=args.domain, sequence_id=seq, clock_id=clock,
                             source_port=args.source_port)
            follow = build_follow_up(domain=args.domain, sequence_id=seq, clock_id=clock,
                                     source_port=args.source_port, correction_ns=args.correction_ns)
            if args.mode == "sync-only":
                send_with_repeats(sock, sync, args.host, args.port, "Sync", seq,
                                  args.sync_extra, args.repeat_gap_ms)
            elif args.mode == "follow-only":
                send_with_repeats(sock, follow, args.host, args.port, "Follow_Up", seq,
                                  args.follow_extra, args.repeat_gap_ms)
            elif args.order == "follow-first":
                send_with_repeats(sock, follow, args.host, args.port, "Follow_Up", seq,
                                  args.follow_extra, args.repeat_gap_ms)
                time.sleep(args.gap_ms / 1000.0)
                send_with_repeats(sock, sync, args.host, args.port, "Sync", seq,
                                  args.sync_extra, args.repeat_gap_ms)
            else:
                send_with_repeats(sock, sync, args.host, args.port, "Sync", seq,
                                  args.sync_extra, args.repeat_gap_ms)
                time.sleep(args.gap_ms / 1000.0)
                send_with_repeats(sock, follow, args.host, args.port, "Follow_Up", seq,
                                  args.follow_extra, args.repeat_gap_ms)
            if i + 1 < args.count:
                time.sleep(args.burst_gap_ms / 1000.0)
        print("[done] 发送完成")
        return 0
    finally:
        sock.close()


if __name__ == "__main__":
    raise SystemExit(main())
