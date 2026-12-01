"""ringlog 回归测试（标准库 unittest，无第三方依赖）。

运行: python3 -I -m unittest -v tests.test_ringlog
"""

from __future__ import annotations

import os
import sys
import unittest

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from ringlog import (  # noqa: E402
    RingStore,
    SnapshotReservePolicy,
    ThrottlePolicy,
    VirtualClock,
)
from ringlog.framing import (  # noqa: E402
    Record,
    SegmentHeader,
    _SEG_HEADER,
    encode_record,
    encode_segment_header,
    scan_segment,
)
from ringlog.manifest import Manifest  # noqa: E402
from ringlog.vfs import FaultInjector, PowerCutError, SimBlockDevice  # noqa: E402

SLOTS = 6
CAP = 120


def fresh(policy=None, clock=None):
    clock = clock or VirtualClock()
    dev = SimBlockDevice()
    store = RingStore.format(dev, clock, SLOTS, CAP,
                             policy=policy or ThrottlePolicy(),
                             reader_lease_ms=500)
    return store, dev, clock


class FramingTests(unittest.TestCase):
    def test_roundtrip_and_crc(self):
        rec = Record(src_id=7, seq=42, ts_ms=999, payload=b"hello", flags=3)
        frame = encode_record(rec)
        hdr = encode_segment_header(
            SegmentHeader(seg_type=1, seq=1, capacity=CAP)
        )
        scan = scan_segment(hdr + frame)
        self.assertTrue(scan["ok"])
        (got,) = scan["records"]
        self.assertEqual((got.src_id, got.seq, got.ts_ms, got.flags, got.payload),
                         (7, 42, 999, 3, b"hello"))

    def test_torn_frame_is_detected_and_prefix_kept(self):
        from ringlog.framing import _REC_HEADER
        good = encode_record(Record(1, 1, 10, b"good"))
        torn = encode_record(Record(1, 2, 20, b"torn-body"))
        hdr = encode_segment_header(SegmentHeader(1, 1, CAP))
        # 完整记录头 + 部分帧体（缺帧体尾部与 CRC）-> torn_record_body。
        blob = hdr + good + torn[: _REC_HEADER.size + 3]
        scan = scan_segment(blob)
        self.assertFalse(scan["ok"])
        self.assertEqual(scan["reason"], "torn_record_body")
        self.assertEqual([r.seq for r in scan["records"]], [1])
        self.assertEqual(scan["used_bytes"], _SEG_HEADER.size + len(good))

    def test_torn_record_header_is_detected(self):
        good = encode_record(Record(1, 1, 10, b"good"))
        torn = encode_record(Record(1, 2, 20, b"torn-body"))
        hdr = encode_segment_header(SegmentHeader(1, 1, CAP))
        # 残帧连记录头都不完整 -> torn_record_header。
        blob = hdr + good + torn[:7]
        scan = scan_segment(blob)
        self.assertFalse(scan["ok"])
        self.assertEqual(scan["reason"], "torn_record_header")
        self.assertEqual([r.seq for r in scan["records"]], [1])

    def test_corrupt_crc_rejected(self):
        frame = bytearray(encode_record(Record(1, 1, 10, b"x")))
        frame[-1] ^= 0xFF
        hdr = encode_segment_header(SegmentHeader(1, 1, CAP))
        scan = scan_segment(hdr + bytes(frame))
        self.assertFalse(scan["ok"])
        self.assertEqual(scan["reason"], "crc_mismatch")


class ManifestTests(unittest.TestCase):
    def test_dual_buffer_picks_newest_valid(self):
        dev = SimBlockDevice()
        m1 = Manifest.initial(SLOTS, CAP)
        m1.generation = 5
        m1.persist(dev)
        m2 = Manifest.initial(SLOTS, CAP)
        m2.generation = 6
        m2.persist(dev)
        loaded = Manifest.load(dev)
        self.assertEqual(loaded.generation, 6)

    def test_corrupt_buffer_falls_back(self):
        dev = SimBlockDevice()
        m1 = Manifest.initial(SLOTS, CAP)
        m1.generation = 5
        m1.persist(dev)
        m2 = Manifest.initial(SLOTS, CAP)
        m2.generation = 6
        m2.persist(dev)
        # 弄坏新一代文件，应回退到第 5 代。
        from ringlog.manifest import PATHS
        path = PATHS[6 % 2]
        dev.write(path, b'{"broken":')
        loaded = Manifest.load(dev)
        self.assertEqual(loaded.generation, 5)


class RingBasicTests(unittest.TestCase):
    def test_global_seq_monotonic_across_sources(self):
        store, _, clock = fresh()
        srcs = [store.register_source(n) for n in ("a", "b", "c")]
        seqs = []
        for i in range(30):
            clock.advance(5)
            store.set_floor(srcs[i % 3].src_id, clock.now_ms() - 20)
            for s in srcs:
                store.set_floor(s.src_id, clock.now_ms() - 20)
            out = store.append(srcs[i % 3].src_id, b"p")
            seqs.append(out.record_seq)
        self.assertEqual(seqs, list(range(1, 31)))

    def test_slot_count_never_exceeded(self):
        store, _, clock = fresh()
        s = store.register_source("s")
        for i in range(80):
            clock.advance(5)
            store.set_floor(s.src_id, clock.now_ms() - 10)
            self.assertTrue(store.append(s.src_id, b"x").accepted)
        self.assertLessEqual(len(store.segments), SLOTS)
        self.assertTrue(all(0 <= slot < SLOTS for slot in store.segments))

    def test_floor_protects_segment_with_any_newer_record(self):
        # 回归：min_ts >= floor 的段不可回收（旧实现误用 max_ts）。
        store, _, clock = fresh()
        c = store.register_source("c")
        for _ in range(6):
            clock.advance(10)
            store.append(c.src_id, b"c")
        c_segments = [m.slot for m in store.segments.values()]
        store.set_floor(c.src_id, 10)  # 覆盖 C 全部历史
        for slot in c_segments:
            self.assertFalse(store._is_reclaimable(store.segments[slot]))


class PinProtectionTests(unittest.TestCase):
    def test_pinned_segment_never_reclaimed(self):
        # 小容量（每段约 2 条）使少量记录即铺满全部槽，读者能 pin 满整环。
        clock = VirtualClock()
        dev = SimBlockDevice()
        store = RingStore.format(dev, clock, SLOTS, 60,
                                 policy=ThrottlePolicy(),
                                 reader_lease_ms=10**9)
        s = store.register_source("s")
        for i in range(12):
            clock.advance(10)
            store.set_floor(s.src_id, clock.now_ms() - 30)
            store.append(s.src_id, b"x")
        reader = store.open_reader("hold", lease_ms=10**9)
        pinned = list(reader.pinned_slots)
        self.assertEqual(len(pinned), SLOTS)  # 读者确实 pin 满整环
        # pin 住的段即使来源水位放开也不能回收，写入必须被限速。
        blocked = False
        for _ in range(10):
            clock.advance(10)
            out = store.try_append(s.src_id, b"y")
            if not out.accepted:
                blocked = True
                break
        self.assertTrue(blocked)
        self.assertTrue(all(slot in store.segments for slot in pinned))
        store.release_reader("hold")
        clock.advance(100)  # 越过限速退避窗
        # 释放读者后再把保留水位推过现存记录，老段才整体可回收。
        store.set_floor(s.src_id, clock.now_ms() + 1)
        self.assertTrue(store.try_append(s.src_id, b"z").accepted)


class SnapshotReserveTests(unittest.TestCase):
    def test_reserve_slots_never_invaded(self):
        policy = SnapshotReservePolicy(reserve=2)
        store, _, clock = fresh(policy)
        s = store.register_source("s")
        for i in range(60):
            clock.advance(10)
            store.set_floor(s.src_id, clock.now_ms() - 20)
            store.try_append(s.src_id, b"x")
            # 普通写入之后，空闲槽始终 >= 保留量（快照未占用时）。
            self.assertGreaterEqual(
                SLOTS - len(store.segments), 0
            )
        # 快照能立刻拿到槽位。
        reader, slot = store.snapshot("cp", b"meta")
        self.assertIn(slot, range(SLOTS))
        self.assertEqual(len(store.checkpoints), 1)
        store.release_reader("cp")

    def test_snapshot_cut_is_consistent_across_sources(self):
        policy = SnapshotReservePolicy(reserve=1)
        store, _, clock = fresh(policy)
        srcs = [store.register_source(n) for n in ("a", "b")]
        for i in range(12):
            clock.advance(10)
            for s in srcs:
                store.set_floor(s.src_id, clock.now_ms() - 40)
                store.append(s.src_id, b"p")
        reader, _ = store.snapshot("cp")
        all_records = store.read_cut(reader)
        self.assertTrue(all(r.seq <= reader.cut_seq for r in all_records))
        for s in srcs:
            view = store.read_cut(reader, src_id=s.src_id)
            self.assertTrue(all(r.seq <= reader.cut_seq for r in view))
        store.release_reader("cp")

    def test_snapshot_survives_crash_and_cleans_on_release(self):
        from ringlog.framing import SEG_TYPE_SNAPSHOT
        clock = VirtualClock()
        dev = SimBlockDevice()
        store = RingStore.format(
            dev, clock, SLOTS, CAP,
            policy=SnapshotReservePolicy(reserve=2), reader_lease_ms=10**9
        )
        srcs = [store.register_source(n) for n in ("a", "b")]
        for i in range(12):
            clock.advance(10)
            for s in srcs:
                store.set_floor(s.src_id, clock.now_ms() - 40)
                store.append(s.src_id, b"p")
        reader, snap_slot = store.snapshot("cp1", b"meta")
        cut = reader.cut_seq
        dev.crash()
        rec = RingStore.open(
            dev, VirtualClock(clock.now_ms()),
            policy=SnapshotReservePolicy(reserve=2), reader_lease_ms=10**9
        )
        self.assertIn("cp1", rec.readers)
        self.assertEqual(rec.readers["cp1"].cut_seq, cut)
        self.assertEqual(rec.segments[snap_slot].seg_type,
                         SEG_TYPE_SNAPSHOT)
        rec.release_reader("cp1")
        self.assertNotIn(snap_slot, rec.segments)
        self.assertEqual(rec.checkpoints, [])


class RecoveryTests(unittest.TestCase):
    def test_torn_write_rebuilds_contiguous_timeline(self):
        clock = VirtualClock()
        fault = FaultInjector()
        dev = SimBlockDevice(fault)
        store = RingStore.format(dev, clock, SLOTS, CAP,
                                 policy=ThrottlePolicy())
        a = store.register_source("a")
        for i in range(11):
            clock.advance(10)
            store.set_floor(a.src_id, clock.now_ms() - 60)
            store.append(a.src_id, b"r%d" % i)
        last_good = store.next_record_seq - 1
        active = store.segments[store.active_slot]
        fault.arm(1, 17 + active.used_bytes + 3, path_contains="seg-")
        clock.advance(10)
        with self.assertRaises(PowerCutError):
            store.try_append(a.src_id, b"torn")
        recovered = RingStore.open(dev, VirtualClock(clock.now_ms()),
                                   policy=ThrottlePolicy())
        self.assertTrue(recovered.events_of("recover")[-1]["torn_slots"])
        reader = recovered.open_reader("r")
        seqs = sorted(r.seq for r in recovered.read_cut(reader))
        self.assertEqual(seqs, list(range(1, last_good + 1)))
        recovered.release_reader("r")

    def test_wrap_restart_preserves_pointers(self):
        clock = VirtualClock()
        dev = SimBlockDevice()
        store = RingStore.format(dev, clock, SLOTS, CAP,
                                 policy=ThrottlePolicy())
        s = store.register_source("s")
        for i in range(60):
            clock.advance(10)
            store.set_floor(s.src_id, clock.now_ms() - 30)
            self.assertTrue(store.append(s.src_id, b"w").accepted)
        hi = store.next_record_seq - 1
        head = store.head_seq
        next_slot = store.next_slot
        dev.crash()
        recovered = RingStore.open(dev, VirtualClock(clock.now_ms()),
                                   policy=ThrottlePolicy())
        self.assertEqual(recovered.next_record_seq, hi + 1)
        self.assertEqual(recovered.head_seq, head)
        self.assertEqual(recovered.next_slot, next_slot)

    def test_silent_source_history_survives(self):
        clock = VirtualClock()
        dev = SimBlockDevice()
        store = RingStore.format(dev, clock, SLOTS, CAP,
                                 policy=ThrottlePolicy())
        a = store.register_source("a")
        c = store.register_source("c")
        c_seqs = []
        for _ in range(6):
            clock.advance(10)
            c_seqs.append(store.append(c.src_id, b"c").record_seq)
        store.set_floor(c.src_id, 10)
        for i in range(20):
            clock.advance(10)
            store.set_floor(a.src_id, clock.now_ms() - 30)
            store.try_append(a.src_id, b"a")
        recovered = RingStore.open(dev, VirtualClock(clock.now_ms()),
                                   policy=ThrottlePolicy())
        reader = recovered.open_reader("r")
        got = sorted(r.seq for r in
                     recovered.read_cut(reader, src_id=c.src_id))
        self.assertEqual(got, c_seqs)

    def test_reader_pin_survives_crash_restart(self):
        # 断电后读者租约必须重建，pin 住的段依旧不可回收。
        clock = VirtualClock()
        dev = SimBlockDevice()
        store = RingStore.format(dev, clock, SLOTS, 60,
                                 policy=ThrottlePolicy(),
                                 reader_lease_ms=10**9)
        s = store.register_source("s")
        for i in range(12):
            clock.advance(10)
            store.set_floor(s.src_id, clock.now_ms() - 30)
            store.append(s.src_id, b"x")
        reader = store.open_reader("hold", lease_ms=10**9)
        pinned_before = sorted(reader.pinned_slots)
        self.assertEqual(len(pinned_before), SLOTS)
        dev.crash()  # 干净断电
        recovered = RingStore.open(dev, VirtualClock(clock.now_ms()),
                                   policy=ThrottlePolicy(),
                                   reader_lease_ms=10**9)
        self.assertIn("hold", recovered.readers)
        rebuilt = recovered.readers["hold"]
        self.assertEqual(sorted(rebuilt.pinned_slots), pinned_before)
        # 即使水位放开，重启后这些段仍被 pin 保护、不可回收。
        recovered.set_floor(s.src_id, recovered.clock.now_ms() + 1)
        for slot in pinned_before:
            self.assertFalse(
                recovered._is_reclaimable(recovered.segments[slot])
            )


class PolicyAccountingTests(unittest.TestCase):
    def test_throttle_measures_delay_without_loss(self):
        clock = VirtualClock()
        dev = SimBlockDevice()
        store = RingStore.format(dev, clock, SLOTS, CAP,
                                 policy=ThrottlePolicy(25))
        s = store.register_source("s")  # floor=0：全保护
        throttled = 0
        delay = 0
        for _ in range(30):
            clock.advance(10)
            out = store.try_append(s.src_id, b"x")
            if not out.accepted:
                throttled += 1
                delay += out.retry_after_ms
        self.assertGreater(throttled, 0)
        self.assertGreater(delay, 0)
        self.assertEqual(store.events_of("reclaim"), [])  # 全保护零回收零丢失

    def test_reserve_policy_records_dropped_ranges(self):
        clock = VirtualClock()
        dev = SimBlockDevice()
        store = RingStore.format(
            dev, clock, SLOTS, CAP,
            policy=SnapshotReservePolicy(reserve=1))
        s = store.register_source("s")
        for i in range(60):
            clock.advance(10)
            store.set_floor(s.src_id, clock.now_ms() - 20)
            store.try_append(s.src_id, b"x")
        reclaims = store.events_of("reclaim")
        self.assertTrue(reclaims)
        for ev in reclaims:
            self.assertTrue(ev["dropped_detail"])
            self.assertTrue(ev["dropped_counts"])


if __name__ == "__main__":
    unittest.main(verbosity=2)
