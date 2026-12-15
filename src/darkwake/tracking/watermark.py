"""Event-time watermark (DESIGN §3.4, P1).

The watermark ``W`` is the tracker's claim about the past: *"I do not expect any more
fixes with event time <= W."* Everything downstream that waits for completeness (the
reorder buffer, gap deadlines) acts only once ``W`` passes. It is computed from the data's
own timestamps, never the wall clock, so a replay at 10x, 100x or ``max`` behaves the same.

    W = max_event_ts_seen - allowed_lateness

``allowed_lateness`` is the price of tolerating disorder: a fix may arrive up to that much
behind the newest one and still be put in order, and every release is delayed by it.

Two things advance ``W``: position fixes, and ``wm`` heartbeats from the ingestor. The
heartbeat matters for a shard with no traffic: with no fixes its ``W`` would freeze, and a
frozen shard would stall every min-watermark downstream (the idle-shard problem).

``W`` never moves backwards: ``max_ts`` only grows.
"""


class Watermark:
    def __init__(self, allowed_lateness_ms: int) -> None:
        if allowed_lateness_ms < 0:
            raise ValueError(f"allowed_lateness_ms must be >= 0, got {allowed_lateness_ms}")
        self._lateness_ms = allowed_lateness_ms
        self._max_ts: int | None = None

    @property
    def value(self) -> int | None:
        """``W`` in epoch ms, or ``None`` before the first observation."""
        return None if self._max_ts is None else self._max_ts - self._lateness_ms

    def observe(self, ts_ms: int) -> bool:
        """Feed an event time; returns True if ``W`` moved forward."""
        if self._max_ts is not None and ts_ms <= self._max_ts:
            return False
        self._max_ts = ts_ms
        return True

    # ------------------------------------------------------------------ checkpoint (§5.2)

    def snapshot(self) -> int | None:
        return self._max_ts

    def restore(self, max_ts: int | None) -> None:
        self._max_ts = max_ts
