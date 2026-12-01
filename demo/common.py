"""演示脚本公共工具：确定性工作负载、表格输出、断言辅助。

演示脚本都以 `python3 -I demo/xxx.py` 运行；-I 隔离模式下 sys.path 不含
cwd，这里显式把仓库根目录加进去。
"""

from __future__ import annotations

import os
import sys

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from ringlog import RingStore, VirtualClock  # noqa: E402
from ringlog.vfs import SimBlockDevice  # noqa: E402

# 演示统一参数：6 个槽位、每段约 6 条记录，环总容量约 36 条。
SLOT_COUNT = 6
SEG_CAPACITY = 120
PAYLOAD = b"log-data"


def banner(title: str) -> None:
    bar = "=" * 72
    print(f"\n{bar}\n{title}\n{bar}")


def section(title: str) -> None:
    print(f"\n--- {title} " + "-" * max(0, 60 - len(title)))


def build_store(policy, clock=None, fault=None):
    clock = clock or VirtualClock()
    dev = SimBlockDevice(fault)
    store = RingStore.format(
        dev, clock,
        slot_count=SLOT_COUNT,
        segment_capacity=SEG_CAPACITY,
        policy=policy,
        reader_lease_ms=500,
    )
    return store, dev, clock


def drive(store, clock, plan, *, sync=True):
    """按 plan 驱动写入。

    plan: [(tick_ms, src_id, payload) | (tick_ms, src_id, None)]
    None 负载表示该来源此刻静默（不写）。
    返回 [(outcome, clock_ms)]。
    """
    results = []
    for tick, src_id, payload in plan:
        clock.set(tick)
        if payload is None:
            continue
        out = store.try_append(src_id, payload, sync=sync)
        results.append((out, clock.now_ms()))
    return results


def print_event_summary(store) -> None:
    kinds = ("append", "seal", "reclaim", "throttle", "block", "snapshot", "recover")
    print("事件统计:")
    for k in kinds:
        n = len(store.events_of(k))
        if n:
            print(f"  {k:9s} {n}")


def assert_eq(actual, expected, label):
    if actual != expected:
        raise AssertionError(f"{label}: 期望 {expected!r}, 实际 {actual!r}")
    print(f"  [OK] {label} = {actual!r}")


def assert_true(cond, label):
    if not cond:
        raise AssertionError(f"{label}: 期望为真")
    print(f"  [OK] {label}")
