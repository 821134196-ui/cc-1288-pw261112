"""可恢复时间线核对：三个断电/静默样例。

场景 1  torn-write：活动段写入记录帧时断电，只持久了前缀，
        重启后残帧被截断、完整帧保留，全局时间线无空洞且序号单调续接。
场景 2  wrap-restart：写穿至少一整圈（槽位回绕复用、段序号持续增大）
        之后断电重启，head/tail/活动段指针正确重建，写入继续回绕。
场景 3  silent-source：来源 C 长期静默，其保护水位停在很久以前，
        重启后 C 的时间线仍可从首条记录连续读到最后一条，不被 A/B 的
        回收动作破坏（受 floor 保护的段不可回收）。

运行: python3 -I demo/recovery_demo.py
"""

from __future__ import annotations

import os
import sys

# python3 -I 不注入脚本目录，先自举 sys.path：仓库根（ringlog 包）+ demo 目录。
_HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, _HERE)
sys.path.insert(0, os.path.dirname(_HERE))

from common import (
    PAYLOAD,
    SEG_CAPACITY,
    SLOT_COUNT,
    assert_eq,
    assert_true,
    banner,
    print_event_summary,
    section,
)
from ringlog import RingStore, ThrottlePolicy, VirtualClock
from ringlog.vfs import FaultInjector, SimBlockDevice


def reopen(dev, clock_ms: int, policy=None) -> RingStore:
    """模拟整机重启：新 store 实例 + 新时钟对象，设备只保留 durable 面。"""
    return RingStore.open(
        dev,
        VirtualClock(clock_ms),
        policy=policy or ThrottlePolicy(),
        reader_lease_ms=500,
    )


def scenario_torn_write():
    banner("场景 1：写到一半断电（torn frame -> 截断恢复）")
    clock = VirtualClock()
    fault = FaultInjector()
    dev = SimBlockDevice(fault)
    store = RingStore.format(
        dev, clock, SLOT_COUNT, SEG_CAPACITY, policy=ThrottlePolicy()
    )
    a = store.register_source("alpha")
    b = store.register_source("beta")

    # 正常写入 11 条（跨多个段，且让活动段在故障前仍有余量）。
    for i in range(11):
        clock.advance(10)
        store.set_floor(a.src_id, clock.now_ms() - 60)
        store.set_floor(b.src_id, clock.now_ms() - 60)
        if i % 2 == 0:
            store.append(a.src_id, PAYLOAD + f"-a{i}".encode())
        else:
            store.append(b.src_id, PAYLOAD + f"-b{i}".encode())

    pre_crash_seq = store.next_record_seq - 1
    pre_crash_segments = sorted(m.seq for m in store.segments.values())
    section(f"断电前：已提交 seq=1..{pre_crash_seq}，存活段 {pre_crash_segments}")

    # 选一个确定能写进当前活动段的负载，保证下一次 fsync 就落在它身上。
    from ringlog.framing import _SEG_HEADER, record_frame_size

    torn_payload = b"torn"
    active_meta = store.segments[store.active_slot]
    assert_true(
        active_meta.used_bytes + record_frame_size(len(torn_payload))
        <= SEG_CAPACITY,
        "当前活动段足以容纳故障帧（故障将落在本段而非新段）",
    )
    active_path = store._seg_path(store.active_slot)
    # 段头 + 已落盘完整帧之后，只多持久 3 个字节的残帧。
    prefix_after_good = _SEG_HEADER.size + active_meta.used_bytes + 3
    fault.arm(1, persist_prefix_bytes=prefix_after_good,
              path_contains="seg-")
    clock.advance(10)
    power_cut = None
    try:
        store.try_append(a.src_id, torn_payload)
    except Exception as exc:  # SimBlockDevice 抛出 PowerCutError
        power_cut = exc
    assert_true(power_cut is not None, "fsync 中途触发模拟断电")
    assert_true(fault.fired, "故障注入确实开火（设备已丢失全部页缓存）")
    # 设备上该段只剩前缀：完整帧 + 残帧。
    raw = dev.read(active_path)
    assert_eq(len(raw), prefix_after_good,
              f"断电后段文件仅持久 {prefix_after_good} 字节（含残帧）")

    # 重启。
    recovered = reopen(dev, clock.now_ms())
    rec_event = recovered.events_of("recover")[-1]
    section("重启恢复")
    print(" recover 事件:", rec_event)
    assert_true(len(rec_event["torn_slots"]) >= 1, "识别出至少 1 个写穿一半的段")

    # 完整帧全部保留、残帧丢弃：时间线必须是连续整数区间。
    reader = recovered.open_reader("post-crash")
    seqs = sorted(r.seq for r in recovered.read_cut(reader))
    lo, hi = recovered.timeline_window()
    assert_eq(seqs, list(range(lo, hi + 1)), "恢复后全局序号无空洞")
    assert_eq(hi, pre_crash_seq, "已 fsync 的最后一条记录不丢")
    assert_eq(lo >= 1, True, "窗口下界合法")
    # 校验完成即释放读者：它 pin 着全部段，不释放则任何写入都必须限速，
    # 这本身也是对“读者持有段不可回收”不变量的一次验证。
    assert_true(
        all(not recovered._is_reclaimable(m)
            for m in recovered.segments.values()),
        "读者持有期间全部段不可回收（pin 保护生效）",
    )
    recovered.release_reader("post-crash")

    # 续接写入：新记录序号严格接在恢复窗口之后。
    recovered.clock.advance(5)
    # 水位前移，让最老段可回收（恢复前各来源 floor=now-60，环已满）。
    recovered.set_floor(a.src_id, recovered.clock.now_ms() - 1)
    recovered.set_floor(b.src_id, recovered.clock.now_ms() - 1)
    out = recovered.try_append(a.src_id, PAYLOAD + b"-after-reboot")
    assert_true(out.accepted, "重启后可以继续写入")
    assert_eq(out.record_seq, hi + 1, "新记录序号单调续接")

    # 再重启一次，验证恢复后的状态本身可再次恢复。
    again = reopen(recovered.dev, recovered.clock.now_ms())
    r2 = again.open_reader("second-boot")
    seqs2 = sorted(r.seq for r in again.read_cut(r2))
    assert_eq(seqs2[-1], hi + 1, "二次重启后续接记录仍在")
    again.release_reader("second-boot")
    print_event_summary(recovered)


def scenario_wrap_restart():
    banner("场景 2：回绕重启（槽位复用 + 段序号单调）")
    clock = VirtualClock()
    dev = SimBlockDevice()
    store = RingStore.format(
        dev, clock, SLOT_COUNT, SEG_CAPACITY, policy=ThrottlePolicy()
    )
    a = store.register_source("alpha")
    store.set_floor(a.src_id, 0)

    # 写 60 条、滑动水位，迫使环回绕多圈；记录每次段序号与槽位复用。
    wrap_observations = []
    for i in range(60):
        clock.advance(10)
        store.set_floor(a.src_id, clock.now_ms() - 30)
        out = store.append(a.src_id, PAYLOAD + f"-w{i}".encode())
        assert_true(out.accepted, f"第 {i} 条写入成功（可回收段及时回收）")
        wrap_observations.append((out.record_seq, out.slot,
                                  store.segments[out.slot].seq))

    slots_used = {slot for _, slot, _ in wrap_observations}
    seg_seqs = [seg_seq for _, _, seg_seq in wrap_observations]
    assert_eq(slots_used <= set(range(SLOT_COUNT)), True,
              f"槽位始终在 {SLOT_COUNT} 个以内循环: {sorted(slots_used)}")
    assert_eq(seg_seqs == sorted(seg_seqs), True, "段序号全程单调不复用")
    assert_true(seg_seqs[-1] > SLOT_COUNT,
              f"段序号已越过槽位数（发生回绕），最大段序号={seg_seqs[-1]}")
    section(f"回绕 {seg_seqs[-1] // SLOT_COUNT} 圈后断电")

    before_hi = store.next_record_seq - 1
    before_head = store.head_seq
    before_next_slot = store.next_slot

    dev.crash()  # 干净断电（无故障注入），页缓存全部丢弃
    recovered = reopen(dev, clock.now_ms())
    section("重启后重建环状态")
    lo, hi = recovered.timeline_window()
    assert_eq(hi, before_hi, "最大记录序号正确重建")
    assert_eq(recovered.head_seq, before_head, "head 段序号正确重建")
    assert_eq(recovered.next_slot, before_next_slot, "下一回绕槽位正确重建")

    # 继续写，验证槽位在新实例里继续回绕。
    new_slots = []
    for i in range(12):
        recovered.clock.advance(10)
        recovered.set_floor(a.src_id, recovered.clock.now_ms() - 30)
        out = recovered.append(a.src_id, PAYLOAD + f"-post{i}".encode())
        assert_true(out.accepted, f"重启后第 {i} 条写入成功")
        new_slots.append(out.slot)
    assert_true(max(new_slots) < SLOT_COUNT, "重启后槽位仍在同一环内循环")
    assert_eq(recovered.next_record_seq, before_hi + 13,
              "全局序号跨重启连续")
    print_event_summary(recovered)


def scenario_silent_source():
    banner("场景 3：一个来源静默（其受保护历史不被其他来源挤掉）")
    clock = VirtualClock()
    dev = SimBlockDevice()
    store = RingStore.format(
        dev, clock, SLOT_COUNT, SEG_CAPACITY, policy=ThrottlePolicy()
    )
    a = store.register_source("alpha")
    b = store.register_source("beta")
    c = store.register_source("charlie")

    # C 先写 6 条早期记录，然后保持静默；C 的水位固定在其最早记录时间，
    # 即“需保护的最早时间”覆盖 C 的全部历史。
    c_seqs = []
    c_first_ts = clock.now_ms() + 10  # 第一条 C 记录将落在的时间戳
    for i in range(6):
        clock.advance(10)
        out = store.append(c.src_id, PAYLOAD + f"-c{i}".encode())
        c_seqs.append(out.record_seq)
    c_floor = c_first_ts  # ts >= c_first_ts 的 C 记录全部受保护
    store.set_floor(c.src_id, c_floor)
    section(f"C 静默，保护水位 floor_ms={c_floor}，C 序号 {c_seqs}")

    # A/B 持续写入并滑动自己的水位。C 保护的段不可回收，因此环写满后
    # A/B 必然遭遇限速——这里测量：多少写入被推迟、累计延迟多少虚拟毫秒。
    blocked_count = 0
    total_delay_ms = 0
    accepted_after_block = 0
    for i in range(24):
        clock.advance(10)
        store.set_floor(a.src_id, clock.now_ms() - 30)
        store.set_floor(b.src_id, clock.now_ms() - 30)
        for src in (a, b):
            out = store.try_append(
                src.src_id, PAYLOAD + f"-{src.name}{i}".encode()
            )
            if not out.accepted:
                blocked_count += 1
                total_delay_ms += out.retry_after_ms
                # 退避后重试：C 的保护不解除，重试仍会被限速，
                # 因此只记录反压而不强行要求成功。
                clock.advance(out.retry_after_ms)
                retry = store.try_append(
                    src.src_id, PAYLOAD + f"-{src.name}{i}".encode()
                )
                if retry.accepted:
                    accepted_after_block += 1

    section("断电重启后核对 C 的时间线")
    recovered = reopen(dev, clock.now_ms())
    rc = recovered.sources[c.src_id]
    assert_eq(rc.name, "charlie", "静默来源注册表恢复")
    assert_eq(rc.floor_ms, c_floor, "静默来源保护水位恢复")

    reader = recovered.open_reader("silent-check")
    c_records = recovered.read_cut(reader, src_id=c.src_id)
    got_seqs = [r.seq for r in c_records]
    assert_eq(got_seqs, c_seqs,
              f"C 的 {len(c_seqs)} 条记录全部存活且序号连续")
    assert_eq([r.payload for r in c_records],
              [PAYLOAD + f"-c{i}".encode() for i in range(6)],
              "C 的负载字节完好")

    # C 从未出现新时间戳：时间戳窗口停在静默前。
    c_lo, c_hi = recovered.source_timeline(c.src_id)
    assert_eq((c_lo, c_hi), (c_first_ts, c_first_ts + 50),
              "C 时间戳窗口停在静默期、边界与写入一致")
    assert_true(
        all(not recovered._is_reclaimable(m)
            for m in recovered.segments.values()
            if c.src_id in m.per_source_min_ts),
        "所有含 C 记录的段始终受 floor 保护、未被回收",
    )
    print(f" C 保护引发的限速次数: {blocked_count}，累计写入延迟: "
          f"{total_delay_ms} ms，退避后成功: {accepted_after_block} 次")
    print(f" C 存活时间戳窗口: [{c_lo}, {c_hi}] ms")
    print_event_summary(recovered)


def main():
    scenario_torn_write()
    scenario_wrap_restart()
    scenario_silent_source()
    banner("全部恢复性断言通过")


if __name__ == "__main__":
    main()
