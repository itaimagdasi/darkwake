"""Paces a replay so event time advances ``speed`` times faster than wall time.

The first event anchors the mapping ``(ts0, wall0)``. Event ``ts`` is then due at

    wall0 + (ts - ts0) / speed

``speed=None`` means "as fast as possible" (benchmarks): nothing is ever due later.

Time is injected (``now``), so tests check exact pacing without sleeping. The clock uses
``time.monotonic``, not ``time.time``: wall-clock time can jump (NTP, DST on some systems),
and a backwards jump would stall the replay.
"""

import time
from collections.abc import Callable


class ReplayClock:
    def __init__(self, speed: float | None, now: Callable[[], float] = time.monotonic) -> None:
        if speed is not None and speed <= 0:
            raise ValueError(f"speed must be > 0 or None (max), got {speed}")
        self._speed = speed
        self._now = now
        self._anchor: tuple[int, float] | None = None  # (first event ts_ms, wall seconds)

    @property
    def speed(self) -> float | None:
        return self._speed

    def delay_for(self, ts_ms: int) -> float:
        """Seconds to wait before emitting the event at ``ts_ms`` (0.0 if it is due)."""
        if self._speed is None:
            return 0.0
        if self._anchor is None:
            self._anchor = (ts_ms, self._now())
            return 0.0
        ts0, wall0 = self._anchor
        due = wall0 + (ts_ms - ts0) / 1000 / self._speed
        return max(0.0, due - self._now())
