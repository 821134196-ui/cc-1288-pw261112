"""定长循环记录盘（ring log）核心包。

模块划分：
- framing:  磁盘帧格式（段头 / 记录头 / CRC），以及段扫描、掉电截断检测
- vfs:      可模拟断电的块设备（写入仅在 fsync 后持久，crash 丢弃未落盘字节）
- manifest: 双缓冲超级块（manifest.a / manifest.b，带 CRC，择新恢复）
- clock:    虚拟时钟，演示中用确定性毫秒时间驱动限速与保留期
- store:    RingStore 主体：多来源写入、保留水位、读者租约、满盘策略
"""

from .clock import VirtualClock
from .framing import Record, SegmentHeader, encode_record, scan_segment
from .manifest import Manifest
from .store import (
    AppendOutcome,
    Reader,
    RingStore,
    ThrottlePolicy,
    SnapshotReservePolicy,
)

__all__ = [
    "VirtualClock",
    "Record",
    "SegmentHeader",
    "encode_record",
    "scan_segment",
    "Manifest",
    "AppendOutcome",
    "Reader",
    "RingStore",
    "ThrottlePolicy",
    "SnapshotReservePolicy",
]
