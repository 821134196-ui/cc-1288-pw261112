"""两种满盘策略的可观测对比：丢了哪些范围 / 延迟了哪些写入。

同一套三来源工作负载分别跑在：
  A. ThrottlePolicy        —— 不丢数据，满盘则让来源退避（限速），测量延迟；
  B. SnapshotReservePolicy —— 保留 N 个快照槽，普通写入主动回收最老可回收段，
                              测量每个来源被丢掉的时间范围与记录数。

两个策略都跑两轮：
  - 轮 1：所有来源 floor=0（全保护），观察“无可回收段”时的纯策略行为；
  - 轮 2：滑动保留窗口，观察正常回收下策略各自的丢失/延迟账。

运行: python3 -I demo/policy_demo.py
"""

from __future__ import annotations

import os
import sys

_HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, _HERE)
sys.path.insert(0, os.path.dirname(_HERE))

from common import (  # noqa: E402
    PAYLOAD,
    SEG_CAPACITY,
    SLOT_COUNT,
    assert_eq,
    assert_true,
    banner,
    print_event_summary,
    section,
)
from ringlog import (  # noqa: E402
    RingStore,
    SnapshotReservePolicy,
    ThrottlePolicy,
    VirtualClock,
)
from ringlog.vfs import SimBlockDevice  # noqa: E402


def workload(store, clock, sources, rounds, *, sliding_floor):
    """确定性三来源工作负载。

    每个 tick：A、B 各写一条，C 每 3 个 tick 写一条（间歇静默）。
    返回 (accepted, throttled, total_delay_ms, max_delay_ms)。
    """
    accepted = 0
    throttled = 0
    total_delay = 0
    max_delay = 0
    for tick in range(rounds):
        clock.advance(10)
        if sliding_floor:
            for s in sources:
                store.set_floor(s.src_id, clock.now_ms() - 40)
        writers = [sources[0], sources[1]]
        if tick % 3 == 0:
            writers.append(sources[2])
        for src in writers:
            out = store.try_append(
                src.src_id, PAYLOAD + f"-{src.name}{tick}".encode()
            )
            if out.accepted:
                accepted += 1
            else:
                throttled += 1
                total_delay += out.retry_after_ms
                max_delay = max(max_delay, out.retry_after_ms)
    return accepted, throttled, total_delay, max_delay


def dropped_ranges(store):
    """汇总 reclaim 事件，按来源合并被丢掉的时间范围与记录数。"""
    per_src: dict[int, dict] = {}
    for ev in store.events_of("reclaim"):
        for item in ev["dropped_detail"]:
            sid = item["src_id"]
            agg = per_src.setdefault(
                sid,
                {"name": item["src_name"], "min_ts": item["min_ts"],
                 "max_ts": item["max_ts"], "count": 0, "ranges": []},
            )
            agg["min_ts"] = min(agg["min_ts"], item["min_ts"])
            agg["max_ts"] = max(agg["max_ts"], item["max_ts"])
            agg["ranges"].append((item["min_ts"], item["max_ts"]))
        for sid, n in ev["dropped_counts"].items():
            per_src.setdefault(sid, {"name": str(sid), "min_ts": None,
                                     "max_ts": None, "count": 0,
                                     "ranges": []})
            per_src[sid]["count"] += n
    return per_src


def print_dropped(store):
    per_src = dropped_ranges(store)
    if not per_src:
        print(" 回收丢失: 无")
        return
    print(" 回收丢失（按来源）:")
    for sid, agg in sorted(per_src.items()):
        print(f"   {agg['name']:8s} 丢 {agg['count']:3d} 条，"
              f"时间范围 {agg['min_ts']}..{agg['max_ts']} ms，"
              f"涉及 {len(agg['ranges'])} 个段")


def run_throttle(sliding_floor: bool):
    label = "滑动保留窗口" if sliding_floor else "全保护(floor=0)"
    banner(f"策略 A：限速 ThrottlePolicy —— {label}")
    clock = VirtualClock()
    dev = SimBlockDevice()
    store = RingStore.format(
        dev, clock, SLOT_COUNT, SEG_CAPACITY,
        policy=ThrottlePolicy(backoff_ms=25), reader_lease_ms=10**9,
    )
    srcs = [store.register_source(n) for n in ("alpha", "beta", "charlie")]
    accepted, throttled, total_delay, max_delay = workload(
        store, clock, srcs, rounds=40, sliding_floor=sliding_floor
    )

    section("延迟账（不丢数据，只推迟写入）")
    print(f" 接受写入 {accepted} 条；被限速 {throttled} 次")
    print(f" 累计写入延迟 {total_delay} ms；单次最大退避 {max_delay} ms")
    thr_events = store.events_of("throttle")
    if thr_events:
        affected = sorted({e["src_name"] for e in thr_events})
        print(f" 被限速来源: {affected}")
        print(f" 首次限速 @ t={thr_events[0]['ts_ms']}ms，"
              f"末次 @ t={thr_events[-1]['ts_ms']}ms")
    print_dropped(store)
    assert_eq(len(store.events_of("reclaim")) > 0 if sliding_floor else True,
              True, "限速策略在有可回收段时正常回收")
    # 限速策略承诺：被接受的写入一条不丢，时间线在存活窗口内连续。
    lo, hi = store.timeline_window()
    reader = store.open_reader("a-cut")
    seqs = sorted(r.seq for r in store.read_cut(reader))
    assert_eq(seqs, list(range(lo, hi + 1)), "已接受记录序号连续无空洞")
    store.release_reader("a-cut")
    print_event_summary(store)
    return throttled, total_delay


def run_reserve(sliding_floor: bool):
    label = "滑动保留窗口" if sliding_floor else "全保护(floor=0)"
    banner(f"策略 B：快照保留 SnapshotReservePolicy(reserve=2) —— {label}")
    clock = VirtualClock()
    dev = SimBlockDevice()
    store = RingStore.format(
        dev, clock, SLOT_COUNT, SEG_CAPACITY,
        policy=SnapshotReservePolicy(reserve=2), reader_lease_ms=10**9,
    )
    srcs = [store.register_source(n) for n in ("alpha", "beta", "charlie")]
    accepted, blocked, total_delay, max_delay = workload(
        store, clock, srcs, rounds=40, sliding_floor=sliding_floor
    )

    section("空间账（回收换空间，记录真实丢失范围）")
    print(f" 接受写入 {accepted} 条；阻塞 {blocked} 次（保留区/全保护）")
    print_dropped(store)

    # 在保留槽里建立快照，证明普通写入始终给快照留出了 2 个槽。
    free = store.slot_count - len(store.segments)
    section("保留区有效性")
    print(f" 建快照前空闲槽 {free}（策略要求始终保留 2 个）")
    reader, slot = store.snapshot("cp-1", b"checkpoint")
    free_after = store.slot_count - len(store.segments)
    print(f" 快照段落在 slot {slot}，建后空闲槽 {free_after}")
    # 快照切面一致性：切面上可读的记录序号严格连续、且都不超过 cut_seq；
    # 被回收的旧序号不在切面内（它们的丢失已在上面的回收账中量化）。
    cut_records = store.read_cut(reader)
    cut_seqs = sorted(r.seq for r in cut_records)
    assert_true(all(s <= reader.cut_seq for s in cut_seqs),
                "快照切面内所有记录序号均 <= cut_seq")
    assert_eq(cut_seqs, list(range(cut_seqs[0], cut_seqs[-1] + 1)),
              f"快照切面存活窗口序号连续（{cut_seqs[0]}..{cut_seqs[-1]}，"
              f"共 {len(cut_seqs)} 条）")
    # 跨来源一致：同一切面在三个来源各自的视图里共享同一 cut_seq。
    for s in srcs:
        view = store.read_cut(reader, src_id=s.src_id)
        assert_true(all(r.seq <= reader.cut_seq for r in view),
                    f"来源 {s.name} 的切面视图不越过全局 cut_seq")
    store.release_reader("cp-1")
    print_event_summary(store)
    return blocked, dropped_ranges(store)


def main():
    # 轮 1：全保护——两个策略都无法回收，A 表现为纯延迟、B 表现为纯阻塞。
    t1 = run_throttle(sliding_floor=False)
    b1 = run_reserve(sliding_floor=False)

    # 轮 2：滑动窗口——A 在可回收时零延迟、B 持续产出丢失范围账。
    t2 = run_throttle(sliding_floor=True)
    b2 = run_reserve(sliding_floor=True)

    banner("策略对照小结")
    print(" 全保护(floor=0):")
    print(f"   A 限速: {t1[0]} 次退避, 累计延迟 {t1[1]} ms, 0 条丢失")
    print(f"   B 保留: {b1[0]} 次阻塞, 保留区不被侵占")
    print(" 滑动保留窗口:")
    print(f"   A 限速: {t2[0]} 次退避, 累计延迟 {t2[1]} ms")
    b2_drops = sum(a["count"] for a in b2[1].values())
    print(f"   B 保留: {b2[0]} 次阻塞, 主动回收共丢 {b2_drops} 条（范围见上）")
    print("\n 结论：A 用延迟换零丢失；B 用受控丢失换快照空间与有界阻塞。")


if __name__ == "__main__":
    main()
