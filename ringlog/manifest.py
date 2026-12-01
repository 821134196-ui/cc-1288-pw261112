"""双缓冲超级块（manifest）。

manifest 保存回放段扫描结果之外、无法从数据段自身推断的元数据：
来源注册表与保留水位、环的 head/tail/槽位、读者租约、快照/检查点目录。

持久化采用两份文件交替写（manifest.a / manifest.b）：写 tmp -> fsync ->
原子 rename -> fsync，再带整包 CRC。恢复时两份都读，CRC 合法者取世代号
（generation）更大的一份；任一份损坏都不影响启动，这正是双缓冲的目的。
"""

from __future__ import annotations

import json
import struct
import zlib
from dataclasses import dataclass

from .vfs import BlockDevice

PATHS = ("manifest.a", "manifest.b")
_TMP = "manifest.tmp"
_TRAILER = struct.Struct("!I")  # crc32


@dataclass
class Manifest:
    data: dict
    generation: int = 0

    # ---- 便捷访问 -------------------------------------------------------
    @staticmethod
    def initial(slot_count: int, segment_capacity: int) -> "Manifest":
        return Manifest(
            generation=1,
            data={
                "slot_count": slot_count,
                "segment_capacity": segment_capacity,
                "next_slot": 0,          # 下一个可分配槽位（环回绕索引）
                "head_seq": 0,           # 最老存活段序号；0 表示尚无段
                "next_seg_seq": 1,       # 下一个段序号
                "next_record_seq": 1,    # 下一个全局记录序号
                "active_slot": None,     # 当前可写段槽位
                "sources": {},           # src_id -> {"name":..., "floor_ms":..., "created_ms":...}
                "next_source_id": 1,
                "segments": {},          # slot -> {"seq":..., "seg_type":..., "sealed":...}
                "readers": {},           # reader_id -> {"cut_seq":..., "expires_ms":..., "snapshot":...}
                "checkpoints": [],       # [{"slot":..., "seq":..., "cut_seq":...}]
                "checkpoint_counter": 0,
            },
        )

    # ---- 序列化 ---------------------------------------------------------
    def _encode(self) -> bytes:
        payload = json.dumps(
            {"generation": self.generation, "data": self.data},
            separators=(",", ":"),
            sort_keys=True,
        ).encode("utf-8")
        return payload + _TRAILER.pack(zlib.crc32(payload))

    @staticmethod
    def _decode(blob: bytes) -> "Manifest | None":
        if len(blob) < _TRAILER.size:
            return None
        payload, trailer = blob[: -_TRAILER.size], blob[-_TRAILER.size :]
        (crc,) = _TRAILER.unpack(trailer)
        if zlib.crc32(payload) != crc:
            return None
        try:
            obj = json.loads(payload.decode("utf-8"))
            return Manifest(data=obj["data"], generation=obj["generation"])
        except (ValueError, KeyError, UnicodeDecodeError):
            return None

    # ---- 设备 IO ---------------------------------------------------------
    def persist(self, dev: BlockDevice) -> None:
        """原子落盘：tmp 写全并 fsync，rename 替换当前世代文件，再 fsync。"""
        target = PATHS[self.generation % 2]
        dev.write(_TMP, self._encode())
        dev.fsync(_TMP)
        dev.rename(_TMP, target)
        dev.fsync(target)

    @staticmethod
    def load(dev: BlockDevice) -> "Manifest | None":
        candidates: list[Manifest] = []
        for path in PATHS:
            if not dev.exists(path):
                continue
            m = Manifest._decode(dev.read(path))
            if m is not None:
                candidates.append(m)
        if not candidates:
            return None
        candidates.sort(key=lambda m: m.generation)
        return candidates[-1]
