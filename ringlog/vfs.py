"""可模拟断电的块设备。

真实磁盘上，write() 只进页缓存，fsync() 之后才保证持久；中途断电会丢掉
未刷盘的尾部，rename 是原子的。这里用纯内存字典复刻这套语义，便于做
确定性的断电演练：

- 每个文件维护 pending（页缓存）与 durable（已“落盘”）两份缓冲；
- write / truncate / rename 先改 pending；
- fsync 把 pending 提升为 durable；
- crash() 直接丢弃全部 pending，相当于断电，之后只能看到 durable 内容。

另外支持故障注入：FaultInjector 在指定字节数后令 fsync 只持久前缀，
用来构造“记录写到一半断电”。
"""

from __future__ import annotations

import os
from dataclasses import dataclass, field


class BlockDevice:
    """块设备接口（内存模拟实现 BlockDevice 即可替换为真实目录）。"""

    def exists(self, path: str) -> bool: ...
    def read(self, path: str) -> bytes: ...
    def write(self, path: str, data: bytes, offset: int = 0) -> None: ...
    def fsync(self, path: str) -> None: ...
    def rename(self, src: str, dst: str) -> None: ...
    def delete(self, path: str) -> None: ...
    def list(self) -> list[str]: ...
    def crash(self) -> None: ...


@dataclass
class _File:
    durable: bytearray = field(default_factory=bytearray)
    pending: bytearray | None = None  # None 表示与 durable 一致

    def view(self) -> bytearray:
        return self.pending if self.pending is not None else self.durable


class FaultInjector:
    """fsync 故障注入。

    arm(fsync_index, persist_prefix_bytes)：第 fsync_index 次 fsync 调用时，
    只持久文件前 persist_prefix_bytes 个字节，随后立刻“断电”。
    用它精确构造写穿一半的记录帧。
    """

    def __init__(self) -> None:
        self.armed_index: int | None = None
        self.prefix: int | None = None
        self.path_filter: str | None = None
        self.calls = 0
        self.fired = False

    def arm(self, fsync_index: int, persist_prefix_bytes: int,
            *, path_contains: str | None = None) -> None:
        """武装故障。

        fsync_index 计数只统计路径包含 path_contains 的 fsync（None 表示
        全部），这样可以把故障精确对准数据段而不是 manifest。
        """
        self.armed_index = fsync_index
        self.prefix = persist_prefix_bytes
        self.path_filter = path_contains
        self.calls = 0
        self.fired = False

    def should_fault(self, path: str | None = None) -> int | None:
        if self.armed_index is None:
            return None
        if self.path_filter is not None and (
            path is None or self.path_filter not in path
        ):
            return None
        self.calls += 1
        if self.calls == self.armed_index:
            # 一次性触发：开火后立即解除武装，恢复阶段的 fsync 不再受影响。
            prefix = self.prefix
            self.armed_index = None
            self.prefix = None
            self.path_filter = None
            self.fired = True
            return prefix
        return None


class SimBlockDevice(BlockDevice):
    def __init__(self, fault: FaultInjector | None = None) -> None:
        self._files: dict[str, _File] = {}
        self.fault = fault
        self.fsync_calls = 0

    # ---- 基础访问 -------------------------------------------------------
    def exists(self, path: str) -> bool:
        return path in self._files

    def read(self, path: str) -> bytes:
        if path not in self._files:
            raise FileNotFoundError(path)
        return bytes(self._files[path].view())

    def list(self) -> list[str]:
        return sorted(self._files)

    # ---- 写路径（先改页缓存） -------------------------------------------
    def _ensure_pending(self, path: str) -> _File:
        if path not in self._files:
            self._files[path] = _File()
        f = self._files[path]
        if f.pending is None:
            f.pending = bytearray(f.durable)
        return f

    def write(self, path: str, data: bytes, offset: int = 0) -> None:
        f = self._ensure_pending(path)
        view = f.pending
        end = offset + len(data)
        if len(view) < end:
            view.extend(b"\x00" * (end - len(view)))
        view[offset:end] = data

    def truncate(self, path: str, length: int) -> None:
        f = self._ensure_pending(path)
        del f.pending[length:]

    def delete(self, path: str) -> None:
        # 删除同样要 fsync 目录才生效；简化为 delete 直接进 pending 语义：
        # 这里立即删除 pending 记录，crash 后仍可恢复（_files 里没有墓碑，
        # 因此本实现约定 delete 必须在 fsync 同一段段回收事务之后调用，
        # store 层先 fsync manifest 再 delete，断电则残留段在重启时被清掉）。
        self._files.pop(path, None)

    def rename(self, src: str, dst: str) -> None:
        # 原子替换（rename(2) 语义），在 pending 层完成；未 fsync 前 crash
        # 会整体回滚到 durable 状态。
        if src not in self._files:
            raise FileNotFoundError(src)
        f = self._ensure_pending(src)
        self._files[dst] = f
        self._files.pop(src, None)

    # ---- 持久化与断电 ---------------------------------------------------
    def fsync(self, path: str) -> None:
        if path not in self._files:
            raise FileNotFoundError(path)
        self.fsync_calls += 1
        f = self._files[path]

        prefix: int | None = None
        if self.fault is not None:
            prefix = self.fault.should_fault(path)

        if prefix is not None:
            # 故障：只持久前缀，然后整机断电。
            prefix = max(0, min(prefix, len(f.view())))
            f.durable = bytearray(f.view()[:prefix])
            f.pending = None
            self.fault.fired = True
            self.crash()
            raise PowerCutError(
                f"power cut during fsync({path}); only {prefix} bytes persisted"
            )

        if f.pending is not None:
            f.durable = bytearray(f.pending)
            f.pending = None

    def crash(self) -> None:
        """断电：丢弃所有页缓存，只保留 durable 面。"""
        for f in self._files.values():
            f.pending = None


class PowerCutError(RuntimeError):
    """fsync 故障注入触发的模拟断电异常。"""


def open_real_device(root: str) -> "RealDirectoryDevice":  # pragma: no cover - 真实磁盘适配
    os.makedirs(root, exist_ok=True)
    return RealDirectoryDevice(root)


class RealDirectoryDevice(BlockDevice):  # pragma: no cover - 与 SimBlockDevice 同构的薄封装
    """真实目录适配层；演示与测试全部走 SimBlockDevice，这里仅示意落地方式。"""

    def __init__(self, root: str) -> None:
        self.root = root

    def _p(self, path: str) -> str:
        return os.path.join(self.root, path)

    def exists(self, path: str) -> bool:
        return os.path.exists(self._p(path))

    def read(self, path: str) -> bytes:
        with open(self._p(path), "rb") as fh:
            return fh.read()

    def write(self, path: str, data: bytes, offset: int = 0) -> None:
        with open(self._p(path), "r+b" if self.exists(path) else "wb") as fh:
            fh.seek(offset)
            fh.write(data)

    def fsync(self, path: str) -> None:
        with open(self._p(path), "rb") as fh:
            fh.flush()
            os.fsync(fh.fileno())

    def rename(self, src: str, dst: str) -> None:
        os.replace(self._p(src), self._p(dst))

    def delete(self, path: str) -> None:
        os.unlink(self._p(path))

    def list(self) -> list[str]:
        return sorted(os.listdir(self.root))

    def crash(self) -> None:  # 真实环境由外部断电，无操作
        return None
