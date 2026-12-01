"""磁盘帧格式。

物理布局（每个段文件）::

    [SEG_HEADER][REC_FRAME][REC_FRAME]...

记录帧::

    magic(4)=b'RLOG' | ver(1) | src_id(2) | flags(1) | seq(8) | ts_ms(8) |
    payload_len(4) | payload | crc32(4，覆盖 magic..payload)

段头::

    magic(4)=b'RSEG' | ver(1) | seg_type(1) | seq(8) | capacity(4)

段头在创建段时一次写全并 fsync，因此恢复时不会遇到“写穿一半”的段头；
掉电只会截断段尾最后一个未 fsync 的记录帧。
"""

from __future__ import annotations

import struct
import zlib
from dataclasses import dataclass

MAGIC_RECORD = b"RLOG"
MAGIC_SEGMENT = b"RSEG"
VERSION = 1

SEG_TYPE_LOG = 1
SEG_TYPE_SNAPSHOT = 2

# 标志位
FLAG_NONE = 0
FLAG_SNAPSHOT_BOUND = 1  # 该记录是一次跨来源切面的最后写入点

_REC_HEADER = struct.Struct("!4sBBHQQI")  # magic, ver, flags(B), src_id(H), seq, ts, payload_len
_SEG_HEADER = struct.Struct("!4sBBQI")   # magic, ver, seg_type, seq, capacity
CRC_SIZE = 4

# 保留来源 id：0 表示系统/快照元数据，真实来源从 1 起编号。
SOURCE_ID_SYSTEM = 0


@dataclass
class SegmentHeader:
    seg_type: int
    seq: int
    capacity: int


@dataclass
class Record:
    """一条已落盘记录的解析结果。"""

    src_id: int
    seq: int          # 全局单调序号（所有来源共享一个序号空间）
    ts_ms: int        # 虚拟毫秒时间戳
    payload: bytes
    flags: int = FLAG_NONE


def encode_segment_header(header: SegmentHeader) -> bytes:
    return _SEG_HEADER.pack(MAGIC_SEGMENT, VERSION, header.seg_type, header.seq, header.capacity)


def encode_record(record: Record) -> bytes:
    body = _REC_HEADER.pack(
        MAGIC_RECORD,
        VERSION,
        record.src_id,
        record.flags,
        record.seq,
        record.ts_ms,
        len(record.payload),
    ) + record.payload
    return body + struct.pack("!I", zlib.crc32(body))


def record_frame_size(payload_size: int) -> int:
    return _REC_HEADER.size + payload_size + CRC_SIZE


def _err(reason: str, *, valid_records: list[Record], used: int, header: SegmentHeader | None):
    return {
        "ok": False,
        "reason": reason,
        "records": valid_records,
        "used_bytes": used,
        "header": header,
    }


def scan_segment(data: bytes) -> dict:
    """扫描一个段的全部字节。

    返回::
        {"ok": True,  "records": [...], "used_bytes": n, "header": SegmentHeader,
         "clean_eof": bool}
        {"ok": False, "reason": ...,    ...}

    ok=False 的段不可信，恢复时按段尾截断处理（段头之前的完整帧保留）。
    """
    if len(data) < _SEG_HEADER.size:
        return _err("torn_segment_header", valid_records=[], used=0, header=None)

    magic, ver, seg_type, seq, capacity = _SEG_HEADER.unpack_from(data, 0)
    if magic != MAGIC_SEGMENT or ver != VERSION:
        return _err("bad_segment_header", valid_records=[], used=0, header=None)
    header = SegmentHeader(seg_type=seg_type, seq=seq, capacity=capacity)

    offset = _SEG_HEADER.size
    records: list[Record] = []
    size = len(data)

    while offset < size:
        # 头部不完整：掉电截断，属于可恢复的“写一半”。
        if size - offset < _REC_HEADER.size:
            return {
                "ok": False, "reason": "torn_record_header",
                "records": records, "used_bytes": offset, "header": header,
            }
        magic, ver, src_id, flags, seqno, ts_ms, payload_len = _REC_HEADER.unpack_from(data, offset)
        if magic != MAGIC_RECORD or ver != VERSION:
            return _err("corrupt_magic", valid_records=records, used=offset, header=header)

        frame_end = offset + _REC_HEADER.size + payload_len + CRC_SIZE
        if frame_end > size:
            # 帧体或 CRC 被截断：最后一帧没写完。
            return {
                "ok": False, "reason": "torn_record_body",
                "records": records, "used_bytes": offset, "header": header,
            }

        body = data[offset : frame_end - CRC_SIZE]
        (crc_stored,) = struct.unpack_from("!I", data, frame_end - CRC_SIZE)
        if zlib.crc32(body) != crc_stored:
            return _err("crc_mismatch", valid_records=records, used=offset, header=header)

        records.append(Record(src_id=src_id, seq=seqno, ts_ms=ts_ms,
                              payload=body[_REC_HEADER.size:], flags=flags))
        offset = frame_end

    return {
        "ok": True, "reason": None, "records": records,
        "used_bytes": offset, "header": header, "clean_eof": True,
    }
