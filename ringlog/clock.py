"""虚拟时钟。

演示需要确定性地观察“限速延迟了多少毫秒写入”，因此不直接用 time.time()，
而是注入一个可手动推进的毫秒时钟。RingStore 只依赖 clock.now_ms()。
"""

from __future__ import annotations


class VirtualClock:
    def __init__(self, start_ms: int = 0) -> None:
        self._now = start_ms

    def now_ms(self) -> int:
        return self._now

    def advance(self, delta_ms: int) -> int:
        if delta_ms < 0:
            raise ValueError("clock cannot move backwards")
        self._now += delta_ms
        return self._now

    def set(self, value_ms: int) -> None:
        if value_ms < self._now:
            raise ValueError("clock cannot move backwards")
        self._now = value_ms
