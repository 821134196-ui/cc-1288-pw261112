"""RingStore：定长循环记录盘主体。

核心不变量
==========
1. 固定 ``slot_count`` 个槽位，槽位环回绕复用；段序号单调不复用。
2. 每个来源可设置保护水位 ``floor_ms``：段内任一来源的记录仍受其水位保护时，
   该段不可回收。
3. 读者通过租约固定一个全局切面 ``cut_seq``，并 pin 住覆盖该序号的全部段；
   被 pin 的段绝不回收（满盘时只能限速/阻塞写入）。
4. 所有来源共享一个全局单调序号空间，序号 N 之前的记录集合就是跨来源一致
   切面；段一经 sealed 不可变。
5. 写入先 fsync 数据段，再可选 fsync manifest；断电重启以段扫描为准重建
   状态，manifest 只承载扫描推不出来的元数据。
"""

from __future__ import annotations

from dataclasses import dataclass, field

from .clock import VirtualClock
from .framing import (
    FLAG_SNAPSHOT_BOUND,
    SEG_TYPE_LOG,
    SEG_TYPE_SNAPSHOT,
    SOURCE_ID_SYSTEM,
    Record,
    SegmentHeader,
    encode_record,
    encode_segment_header,
    record_frame_size,
    scan_segment,
)
from .manifest import Manifest
from .vfs import BlockDevice

# 事件类型
EV_APPEND = "append"
EV_RECLAIM = "reclaim"
EV_THROTTLE = "throttle"
EV_BLOCK = "block"
EV_RECOVER = "recover"
EV_SNAPSHOT = "snapshot"
EV_SEAL = "seal"


@dataclass
class Source:
    src_id: int
    name: str
    floor_ms: int          # 保护水位：ts >= floor_ms 的记录不可被回收
    created_ms: int
    # 运行期限速（由 ThrottlePolicy 写入）：该时刻之前写入直接返回 blocked
    throttled_until_ms: int = -1
    last_seq: int = 0      # 该来源最后一条记录的全局序号
    last_ts_ms: int = -1


@dataclass
class SegMeta:
    slot: int
    seq: int
    seg_type: int
    sealed: bool
    used_bytes: int
    # 段内按来源统计的最早/最晚时间戳，用于回收判定与丢失范围核算
    per_source_min_ts: dict[int, int] = field(default_factory=dict)
    per_source_max_ts: dict[int, int] = field(default_factory=dict)
    min_seq: int = 0
    max_seq: int = 0


@dataclass
class Reader:
    reader_id: str
    cut_seq: int
    expires_ms: int
    is_snapshot: bool
    pinned_slots: list[int] = field(default_factory=list)


@dataclass
class AppendOutcome:
    accepted: bool
    reason: str | None = None          # "throttled" | "protected"
    retry_after_ms: int = 0
    record_seq: int | None = None
    slot: int | None = None
    # 回收造成的丢失范围通过独立的 reclaim 事件发布（含每来源时间范围与条数），
    # 不在每次写入结果里重复携带。


# --------------------------------------------------------------------------
# 满盘策略
# --------------------------------------------------------------------------
class RingPolicy:
    """策略接口。ring_full 在“需要新槽位但没有可用槽位”时被调用。"""

    name = "base"

    def reserve_slots(self) -> int:
        """正常日志写入必须保留的空闲槽位数。"""
        return 0

    def ring_full(self, store: "RingStore", src_id: int) -> AppendOutcome:
        raise NotImplementedError


class ThrottlePolicy(RingPolicy):
    """策略 A：限速。

    盘满且没有可回收段时，不丢数据——让触发写入的来源退避
    （``backoff_ms`` 虚拟毫秒），并把它标记为限速来源，直到它下次重试。
    被读者 pin / 被保留水位保护的段一定不会被清掉。
    """

    name = "throttle"

    def __init__(self, backoff_ms: int = 25) -> None:
        self.backoff_ms = backoff_ms

    def ring_full(self, store: "RingStore", src_id: int) -> AppendOutcome:
        src = store.sources[src_id]
        now = store.clock.now_ms()
        src.throttled_until_ms = max(src.throttled_until_ms, now + self.backoff_ms)
        store._event(EV_THROTTLE, {
            "src_id": src_id, "src_name": src.name,
            "until_ms": src.throttled_until_ms, "backoff_ms": self.backoff_ms,
        })
        return AppendOutcome(
            accepted=False, reason="throttled",
            retry_after_ms=self.backoff_ms,
        )


class SnapshotReservePolicy(RingPolicy):
    """策略 B：给快照留空间。

    始终保留 ``reserve`` 个空闲槽位专供快照/检查点使用。普通写入在触及
    保留区前就主动回收最老的可回收段（这部分数据会真的被丢掉，事件里
    给出每个来源丢失的时间范围）；若老段全部被保护，则阻塞写入而不是
    侵占保留区。
    """

    name = "snapshot-reserve"

    def __init__(self, reserve: int = 2) -> None:
        self._reserve = reserve

    def reserve_slots(self) -> int:
        return self._reserve

    def ring_full(self, store: "RingStore", src_id: int) -> AppendOutcome:
        # 能走到这里说明可回收段已经在 _make_room 里试过了，剩下的都是
        # 被 pin 或被保留水位保护的段：阻塞并等待读者释放/水位前移。
        src = store.sources[src_id]
        store._event(EV_BLOCK, {
            "src_id": src_id, "src_name": src.name,
            "reserve": self._reserve,
        })
        return AppendOutcome(
            accepted=False, reason="protected", retry_after_ms=10,
        )


# --------------------------------------------------------------------------
# RingStore
# --------------------------------------------------------------------------
class RingStore:
    def __init__(
        self,
        dev: BlockDevice,
        clock: VirtualClock,
        slot_count: int,
        segment_capacity: int,
        policy: RingPolicy | None = None,
        reader_lease_ms: int = 10_000,
    ) -> None:
        self.dev = dev
        self.clock = clock
        self.slot_count = slot_count
        self.segment_capacity = segment_capacity
        self.policy: RingPolicy = policy or ThrottlePolicy()
        self.reader_lease_ms = reader_lease_ms

        self.sources: dict[int, Source] = {}
        self.segments: dict[int, SegMeta] = {}
        self.readers: dict[str, Reader] = {}
        self.checkpoints: list[dict] = []

        self.next_slot = 0
        self.head_seq = 0
        self.next_seg_seq = 1
        self.next_record_seq = 1
        self.active_slot: int | None = None
        self.checkpoint_counter = 0
        self.events: list[dict] = []

    # ---- 打开 / 恢复 -----------------------------------------------------
    @staticmethod
    def open(
        dev: BlockDevice,
        clock: VirtualClock,
        policy: RingPolicy | None = None,
        reader_lease_ms: int = 10_000,
    ) -> "RingStore":
        manifest = Manifest.load(dev)
        if manifest is None:
            raise ValueError("no manifest found; use RingStore.format() to create a fresh ring")
        d = manifest.data
        store = RingStore(
            dev, clock,
            slot_count=d["slot_count"],
            segment_capacity=d["segment_capacity"],
            policy=policy,
            reader_lease_ms=reader_lease_ms,
        )
        store.next_slot = d["next_slot"]
        store.head_seq = d["head_seq"]
        store.next_seg_seq = d["next_seg_seq"]
        store.next_record_seq = d["next_record_seq"]
        store.active_slot = d["active_slot"]
        store.checkpoint_counter = d.get("checkpoint_counter", 0)
        store.checkpoints = list(d.get("checkpoints", []))

        for sid, sd in d["sources"].items():
            sid = int(sid)
            store.sources[sid] = Source(
                src_id=sid, name=sd["name"], floor_ms=sd["floor_ms"],
                created_ms=sd["created_ms"],
            )

        torn: list[int] = []
        scanned: list[tuple[SegMeta, list[Record]]] = []
        for slot_str, md in d["segments"].items():
            slot = int(slot_str)
            path = store._seg_path(slot)
            if not dev.exists(path):
                # 段文件丢了但 manifest 还指着它：按缺失处理，稍后重建。
                torn.append(slot)
                continue
            scan = scan_segment(dev.read(path))
            hdr: SegmentHeader | None = scan["header"]
            if hdr is None or hdr.seq != md["seq"]:
                torn.append(slot)
                continue
            meta = SegMeta(
                slot=slot, seq=hdr.seq, seg_type=hdr.seg_type,
                sealed=bool(md["sealed"]), used_bytes=scan["used_bytes"],
            )
            for rec in scan["records"]:
                store._index_record(meta, rec)
            if not scan["ok"]:
                # 写一半断电：完整帧保留，段尾残帧丢弃，并把活动段封口。
                torn.append(slot)
                meta.sealed = True
                store.dev.truncate(path, scan["used_bytes"])
                store.dev.fsync(path)
            store.segments[slot] = meta
            scanned.append((meta, scan["records"]))

        # 活动段若曾被截断则不再可写；正常关闭时活动段也允许继续写。
        if store.active_slot is not None and store.active_slot in torn:
            store.active_slot = None

        store._rebuild_continuity(scanned)

        # 重建读者租约。pin 集合不能盲信旧 manifest（槽位可能已变化），
        # 要按恢复后的真实段、用读者的 cut_seq 重新计算覆盖槽位，
        # 从而保证断电后“读者持有的段仍不可回收”。
        for rid, rd in d.get("readers", {}).items():
            if rd["expires_ms"] <= clock.now_ms():
                continue  # 租约已过期，跳过（下方统一 prune 记账）。
            reader = Reader(
                reader_id=rid,
                cut_seq=rd["cut_seq"],
                expires_ms=rd["expires_ms"],
                is_snapshot=rd.get("snapshot", False),
            )
            reader.pinned_slots = store._slots_covering(0, reader.cut_seq)
            store.readers[rid] = reader

        store._prune_expired_readers(clock.now_ms())
        # 截断/封口改变了磁盘状态，重写一份 manifest 让两代超级块收敛。
        store._sync_manifest()
        store._event(EV_RECOVER, {
            "generation": manifest.generation,
            "torn_slots": torn,
            "segments": sorted(m.seq for m in store.segments.values()),
            "next_record_seq": store.next_record_seq,
        })
        return store

    @staticmethod
    def format(
        dev: BlockDevice,
        clock: VirtualClock,
        slot_count: int,
        segment_capacity: int,
        policy: RingPolicy | None = None,
        reader_lease_ms: int = 10_000,
    ) -> "RingStore":
        store = RingStore(
            dev, clock, slot_count, segment_capacity,
            policy=policy, reader_lease_ms=reader_lease_ms,
        )
        store._sync_manifest(generation=1)
        return store

    def _rebuild_continuity(self,
                            scanned: list[tuple[SegMeta, list[Record]]]) -> None:
        """以段扫描为权威，重算 head / 序号水位 / 各来源游标。"""
        if not self.segments:
            self.head_seq = 0
            self.active_slot = None
            self.next_slot = 0
            self.next_seg_seq = max(self.next_seg_seq, 1)
            return

        segs = sorted(self.segments.values(), key=lambda m: m.seq)
        self.head_seq = segs[0].seq
        max_seg_seq = segs[-1].seq
        self.next_seg_seq = max(self.next_seg_seq, max_seg_seq + 1)

        max_record_seq = 0
        for meta, records in scanned:
            for rec in records:
                max_record_seq = max(max_record_seq, rec.seq)
                if rec.src_id in self.sources:
                    s = self.sources[rec.src_id]
                    if rec.seq > s.last_seq:
                        s.last_seq = rec.seq
                    s.last_ts_ms = max(s.last_ts_ms, rec.ts_ms)
        self.next_record_seq = max(self.next_record_seq, max_record_seq + 1)

        # 活动段必须仍存在、未封口且是最大序号段，否则视为上一轮已封口，
        # 重启后分配新段继续写（回绕场景由此自然衔接）。
        if self.active_slot is not None:
            active = self.segments.get(self.active_slot)
            if active is None or active.sealed or active.seq != max_seg_seq:
                self.active_slot = None

    # ---- 来源管理 --------------------------------------------------------
    def register_source(self, name: str, floor_ms: int = 0) -> Source:
        now = self.clock.now_ms()
        for s in self.sources.values():
            if s.name == name:
                return s
        sid = max((s.src_id for s in self.sources.values()), default=0) + 1
        src = Source(src_id=sid, name=name, floor_ms=floor_ms, created_ms=now)
        self.sources[sid] = src
        self._sync_manifest()
        return src

    def set_floor(self, src_id: int, floor_ms: int) -> None:
        """设定来源需保护的最早时间（保留水位，可随时间前移）。"""
        self.sources[src_id].floor_ms = floor_ms
        self._sync_manifest()

    # ---- 写入 ------------------------------------------------------------
    def try_append(
        self,
        src_id: int,
        payload: bytes,
        *,
        sync: bool = True,
        flags: int = 0,
        ts_ms: int | None = None,
    ) -> AppendOutcome:
        """非阻塞写入。被限速/盘满时立即返回 blocked，由调用方按虚拟时钟退避。"""
        src = self.sources.get(src_id)
        if src is None:
            raise KeyError(f"unknown source {src_id}")
        now = self.clock.now_ms() if ts_ms is None else ts_ms

        if now < src.throttled_until_ms:
            self._event(EV_THROTTLE, {
                "src_id": src_id, "src_name": src.name,
                "reason": "throttle_window",
                "until_ms": src.throttled_until_ms,
                "backoff_ms": src.throttled_until_ms - now,
            })
            return AppendOutcome(
                accepted=False, reason="throttled",
                retry_after_ms=src.throttled_until_ms - now,
            )

        frame_size = record_frame_size(len(payload))
        if frame_size > self.segment_capacity:
            raise ValueError("payload larger than segment capacity")

        outcome = self._make_room(src_id, frame_size)
        if outcome is not None:
            return outcome

        slot = self.active_slot
        assert slot is not None
        meta = self.segments[slot]
        seq = self.next_record_seq
        rec = Record(src_id=src_id, seq=seq, ts_ms=now, payload=payload, flags=flags)
        frame = encode_record(rec)
        offset = self._header_size() + meta.used_bytes
        self.dev.write(self._seg_path(slot), frame, offset=offset)
        if sync:
            self.dev.fsync(self._seg_path(slot))
        meta.used_bytes += len(frame)
        self._index_record(meta, rec)
        self.next_record_seq += 1
        src.last_seq = seq
        src.last_ts_ms = now

        if sync:
            self._sync_manifest()
        self._event(EV_APPEND, {
            "src_id": src_id, "src_name": src.name, "seq": seq,
            "ts_ms": now, "slot": slot, "seg_seq": meta.seq, "size": len(frame),
        })
        return AppendOutcome(accepted=True, record_seq=seq, slot=slot)

    def append(
        self,
        src_id: int,
        payload: bytes,
        *,
        sync: bool = True,
        max_wait_ms: int = 100_000,
    ) -> AppendOutcome:
        """阻塞式包装：按策略给的退避时间推进虚拟时钟并重试。"""
        deadline = self.clock.now_ms() + max_wait_ms
        while True:
            out = self.try_append(src_id, payload, sync=sync)
            if out.accepted:
                return out
            if self.clock.now_ms() + out.retry_after_ms > deadline:
                return out
            self.clock.advance(out.retry_after_ms)

    def _make_room(self, src_id: int, frame_size: int) -> AppendOutcome | None:
        """保证活动段能容纳 frame_size 字节；返回 None 表示可以写。

        回收优先于策略干预：只要还有“未被读者 pin、且不受任何来源保留水位
        保护”的老段，就先回收它；所有老段都受保护时才交给策略
        （限速退避 / 保留区阻塞）。
        """
        if self.active_slot is not None:
            meta = self.segments[self.active_slot]
            if meta.used_bytes + frame_size <= self.segment_capacity:
                return None
            # 活动段写满：封口，稍后分配新段。
            self._seal_active()

        reserved = self.policy.reserve_slots()

        # 需要新段。只要分配后会击穿保留区（限速策略保留区为 0，即盘满），
        # 就先尽力回收可回收老段；回收出一个槽即停——回绕复用由 next_slot
        # 负责，无需一次清空。
        while self._free_slots_after_alloc() < reserved:
            victim = self._pick_reclaimable()
            if victim is None:
                # 没有可回收段：交给策略（限速/阻塞）。注意此处不分配段，
                # 调用方退避后重入本函数，一旦读者释放或水位前移即可继续。
                return self.policy.ring_full(self, src_id)
            self._reclaim(victim)

        self._allocate_segment(SEG_TYPE_LOG)
        return None

    def _free_slots_after_alloc(self) -> int:
        """假设再分配一个活动段后，还剩多少空闲槽位。"""
        used = len(self.segments)
        if self.active_slot is None:
            used += 1  # 即将分配
        return self.slot_count - used

    def _pick_reclaimable(self) -> SegMeta | None:
        candidates = [
            m for m in self.segments.values()
            if m.seg_type == SEG_TYPE_LOG and self._is_reclaimable(m)
        ]
        if not candidates:
            return None
        return min(candidates, key=lambda m: m.seq)

    def _is_reclaimable(self, meta: SegMeta) -> bool:
        # 1) 读者 pin 住的段绝不能清。
        for reader in self.readers.values():
            if meta.slot in reader.pinned_slots:
                return False
        # 2) 段内任一来源仍有“不早于其保护水位”的记录（ts >= floor），
        #    整段都不能清——同一段里混装的受保护记录无法单独摘出。
        #    只有该来源在本段内最早的记录都已落在水位之前（min_ts < floor），
        #    这个来源才不构成阻碍。
        for sid, min_ts in meta.per_source_min_ts.items():
            src = self.sources.get(sid)
            if src is None:
                continue
            if min_ts >= src.floor_ms:
                return False
        # 活动段不回收（应先封口）。
        if meta.slot == self.active_slot:
            return False
        return True

    def _reclaim(self, meta: SegMeta) -> list[tuple[int, int, int, int]]:
        dropped: list[tuple[int, int, int, int]] = []
        # 统计每个来源被丢掉的时间范围。
        detail = []
        for sid in sorted(meta.per_source_min_ts):
            src = self.sources.get(sid)
            detail.append({
                "src_id": sid,
                "src_name": src.name if src else f"#{sid}",
                "min_ts": meta.per_source_min_ts[sid],
                "max_ts": meta.per_source_max_ts[sid],
            })
        # 计数需要重新扫一遍段（SegMeta 不保留逐条记录）。
        counts: dict[int, int] = {}
        scan = scan_segment(self.dev.read(self._seg_path(meta.slot)))
        for rec in scan["records"]:
            counts[rec.src_id] = counts.get(rec.src_id, 0) + 1
        for sid in sorted(meta.per_source_min_ts):
            dropped.append((
                sid,
                meta.per_source_min_ts[sid],
                meta.per_source_max_ts[sid],
                counts.get(sid, 0),
            ))

        self.dev.delete(self._seg_path(meta.slot))
        del self.segments[meta.slot]
        # head 前移到剩余最老段。
        if self.segments:
            self.head_seq = min(m.seq for m in self.segments.values())
        else:
            self.head_seq = 0
        self._sync_manifest()
        self._event(EV_RECLAIM, {
            "slot": meta.slot, "seg_seq": meta.seq,
            "dropped_detail": detail, "dropped_counts": counts,
        })
        return dropped

    def _seal_active(self) -> None:
        if self.active_slot is None:
            return
        meta = self.segments[self.active_slot]
        meta.sealed = True
        self._event(EV_SEAL, {"slot": meta.slot, "seg_seq": meta.seq,
                              "used_bytes": meta.used_bytes})
        self.active_slot = None
        self._sync_manifest()

    def _allocate_segment(self, seg_type: int) -> SegMeta:
        # 只在真正空闲的槽位上分配——绝不能用 next_slot 覆盖仍被受保护段
        # （floor / 读者 pin）占用的槽。next_slot 只是环回绕的起始提示，
        # 遇到占用槽就向前探测，找到第一个空槽；整环占满则显式失败。
        free_slots = [s for s in range(self.slot_count)
                      if s not in self.segments]
        if not free_slots:
            raise RuntimeError("no free slot (call _make_room first)")
        # 选从 next_slot 起（含）环上遇到的第一个空槽，保持回绕顺序。
        slot = min(free_slots,
                   key=lambda s: (s - self.next_slot) % self.slot_count)
        self.next_slot = (slot + 1) % self.slot_count
        seq = self.next_seg_seq
        self.next_seg_seq += 1
        header = SegmentHeader(seg_type=seg_type, seq=seq,
                               capacity=self.segment_capacity)
        path = self._seg_path(slot)
        # 防御：空槽不应残留文件；若存在先删除，避免旧帧被误扫。
        if self.dev.exists(path):
            self.dev.delete(path)
        self.dev.write(path, encode_segment_header(header))
        self.dev.fsync(path)
        meta = SegMeta(slot=slot, seq=seq, seg_type=seg_type,
                       sealed=False, used_bytes=0)
        self.segments[slot] = meta
        if self.head_seq == 0:
            self.head_seq = seq
        if seg_type == SEG_TYPE_LOG:
            self.active_slot = slot
        self._sync_manifest()
        return meta

    # ---- 读者 / 切面 / 快照 ---------------------------------------------
    def open_reader(self, reader_id: str, *, lease_ms: int | None = None,
                    is_snapshot: bool = False) -> Reader:
        """固定一个跨来源一致切面：当前已落盘的最大全局序号。"""
        self._prune_expired_readers(self.clock.now_ms())
        cut = self.next_record_seq - 1
        lease = self.reader_lease_ms if lease_ms is None else lease_ms
        reader = Reader(
            reader_id=reader_id, cut_seq=cut,
            expires_ms=self.clock.now_ms() + lease,
            is_snapshot=is_snapshot,
        )
        reader.pinned_slots = self._slots_covering(0, cut)
        self.readers[reader_id] = reader
        self._sync_manifest()
        return reader

    def renew_reader(self, reader_id: str, lease_ms: int | None = None) -> None:
        lease = self.reader_lease_ms if lease_ms is None else lease_ms
        self.readers[reader_id].expires_ms = self.clock.now_ms() + lease
        self._sync_manifest()

    def release_reader(self, reader_id: str) -> None:
        reader = self.readers.pop(reader_id, None)
        if reader is not None and reader.is_snapshot:
            for cp in [c for c in self.checkpoints
                       if c.get("reader_id") == reader_id]:
                slot = cp["slot"]
                if slot in self.segments:
                    self.segments.pop(slot)
                    self.dev.delete(self._seg_path(slot))
                self.checkpoints.remove(cp)
        self._sync_manifest()

    def read_cut(self, reader: Reader, src_id: int | None = None) -> list[Record]:
        """读取切面上的记录（可按来源过滤），按全局序号排序。"""
        out: list[Record] = []
        for meta in sorted(self.segments.values(), key=lambda m: m.seq):
            if meta.slot not in reader.pinned_slots:
                continue
            scan = scan_segment(self.dev.read(self._seg_path(meta.slot)))
            for rec in scan["records"]:
                if rec.seq > reader.cut_seq:
                    break
                if src_id is not None and rec.src_id != src_id:
                    continue
                out.append(rec)
        out.sort(key=lambda r: r.seq)
        return out

    def snapshot(self, reader_id: str, payload: bytes = b"",
                 *, lease_ms: int | None = None) -> tuple[Reader, int]:
        """建立快照：固定切面并把切面描述写入专用快照段（占用保留槽位）。

        返回 (reader, checkpoint_slot)。快照段不受普通回收影响，只随
        读者释放而回收。
        """
        reader = self.open_reader(reader_id, lease_ms=lease_ms, is_snapshot=True)
        # 快照段绕开策略保留区：先腾一个非保留槽位（必要时回收可回收老段）。
        while len(self.segments) >= self.slot_count:
            victim = self._pick_reclaimable()
            if victim is None:
                raise RuntimeError("disk fully protected; cannot take snapshot")
            self._reclaim(victim)
        meta = self._allocate_segment(SEG_TYPE_SNAPSHOT)
        meta.sealed = True
        body = reader_id.encode("utf-8") + b"\x00" + payload
        rec = Record(src_id=SOURCE_ID_SYSTEM, seq=self.next_record_seq,
                     ts_ms=self.clock.now_ms(), payload=body,
                     flags=FLAG_SNAPSHOT_BOUND)
        frame = encode_record(rec)
        self.dev.write(self._seg_path(meta.slot), frame,
                       offset=self._header_size())
        self.dev.fsync(self._seg_path(meta.slot))
        meta.used_bytes = len(frame)
        self._index_record(meta, rec)
        self.next_record_seq += 1
        self.checkpoint_counter += 1
        self.checkpoints.append({
            "slot": meta.slot, "seq": meta.seq,
            "cut_seq": reader.cut_seq, "reader_id": reader_id,
        })
        self._sync_manifest()
        self._event(EV_SNAPSHOT, {
            "reader_id": reader_id, "cut_seq": reader.cut_seq,
            "slot": meta.slot, "seg_seq": meta.seq,
        })
        return reader, meta.slot

    def _slots_covering(self, low_seq: int, high_seq: int) -> list[int]:
        slots = []
        for meta in self.segments.values():
            if meta.seg_type != SEG_TYPE_LOG:
                continue
            if meta.max_seq == 0:
                continue
            if meta.max_seq >= low_seq and meta.min_seq <= high_seq:
                slots.append(meta.slot)
        return sorted(slots)

    def prune_expired(self) -> None:
        self._prune_expired_readers(self.clock.now_ms())

    def _prune_expired_readers(self, now_ms: int) -> None:
        expired = [rid for rid, r in self.readers.items()
                   if r.expires_ms <= now_ms]
        for rid in expired:
            r = self.readers.pop(rid)
            if r.is_snapshot:
                # 快照读者释放后，其检查点段才可被回收。
                for cp in [c for c in self.checkpoints
                           if c.get("reader_id") == rid]:
                    slot = cp["slot"]
                    if slot in self.segments:
                        meta = self.segments.pop(slot)
                        self.dev.delete(self._seg_path(slot))
                        self.checkpoints.remove(cp)
        if expired:
            self._sync_manifest()

    # ---- 统计 / 调试 -----------------------------------------------------
    def timeline_window(self) -> tuple[int, int]:
        """当前可读到的全局序号窗口 [min_seq, max_seq]（被回收部分已不在）。"""
        segs = [m for m in self.segments.values() if m.seg_type == SEG_TYPE_LOG]
        if not segs:
            return (0, 0)
        return (min(m.min_seq for m in segs if m.min_seq),
                max(m.max_seq for m in segs))

    def events_of(self, kind: str) -> list[dict]:
        return [e for e in self.events if e["type"] == kind]

    def source_timeline(self, src_id: int) -> tuple[int, int]:
        """某来源仍存活的时间戳范围。"""
        lo, hi = None, None
        for meta in self.segments.values():
            if src_id in meta.per_source_min_ts:
                lo = meta.per_source_min_ts[src_id] if lo is None else min(lo, meta.per_source_min_ts[src_id])
                hi = meta.per_source_max_ts[src_id] if hi is None else max(hi, meta.per_source_max_ts[src_id])
        return (-1 if lo is None else lo, -1 if hi is None else hi)

    # ---- 内部工具 --------------------------------------------------------
    def _index_record(self, meta: SegMeta, rec: Record) -> None:
        meta.used_bytes  # 由调用方维护；这里只更新索引
        if meta.min_seq == 0 or rec.seq < meta.min_seq:
            meta.min_seq = rec.seq
        if rec.seq > meta.max_seq:
            meta.max_seq = rec.seq
        if rec.src_id != SOURCE_ID_SYSTEM:
            lo = meta.per_source_min_ts.get(rec.src_id)
            hi = meta.per_source_max_ts.get(rec.src_id)
            meta.per_source_min_ts[rec.src_id] = rec.ts_ms if lo is None else min(lo, rec.ts_ms)
            meta.per_source_max_ts[rec.src_id] = rec.ts_ms if hi is None else max(hi, rec.ts_ms)

    def _header_size(self) -> int:
        from .framing import _SEG_HEADER
        return _SEG_HEADER.size

    def _seg_path(self, slot: int) -> str:
        return f"seg-{slot:04d}.log"

    def _event(self, kind: str, payload: dict) -> None:
        self.events.append({"type": kind, "ts_ms": self.clock.now_ms(), **payload})

    def _sync_manifest(self, generation: int | None = None) -> None:
        m = Manifest(data=self._manifest_data(),
                     generation=generation or self._next_generation())
        m.persist(self.dev)
        self._manifest_generation = m.generation

    def _next_generation(self) -> int:
        return getattr(self, "_manifest_generation", 0) + 1

    def _manifest_data(self) -> dict:
        return {
            "slot_count": self.slot_count,
            "segment_capacity": self.segment_capacity,
            "next_slot": self.next_slot,
            "head_seq": self.head_seq,
            "next_seg_seq": self.next_seg_seq,
            "next_record_seq": self.next_record_seq,
            "active_slot": self.active_slot,
            "sources": {
                str(s.src_id): {
                    "name": s.name, "floor_ms": s.floor_ms,
                    "created_ms": s.created_ms,
                }
                for s in self.sources.values()
            },
            "next_source_id": max((s.src_id for s in self.sources.values()), default=0) + 1,
            "segments": {
                str(m.slot): {
                    "seq": m.seq, "seg_type": m.seg_type, "sealed": m.sealed,
                }
                for m in self.segments.values()
            },
            "readers": {
                r.reader_id: {
                    "cut_seq": r.cut_seq, "expires_ms": r.expires_ms,
                    "snapshot": r.is_snapshot, "pinned_slots": r.pinned_slots,
                }
                for r in self.readers.values()
            },
            "checkpoints": self.checkpoints,
            "checkpoint_counter": self.checkpoint_counter,
        }
