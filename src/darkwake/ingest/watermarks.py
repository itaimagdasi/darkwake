"""When should the ingestor emit a ``wm`` heartbeat? (DESIGN §3.4)

Once each time event time crosses into a new ``interval_ms`` bucket. The heartbeat carries
the *highest event time seen so far*, so it never goes backwards even if the input does.

Why the ingestor and not the trackers: it is the only component that sees the whole input
across all shards. A tracker only knows its own shard, and an idle one knows nothing.

Heartbeats are driven by events, not by a timer: if the input itself has a hole of ten
minutes, no heartbeat is sent inside it (there is no event time to report), and the next
one carries the time the hole ended. That is correct for a replay, where event time *is*
the data.

Pure: no I/O, no clock.
"""


class WatermarkEmitter:
    def __init__(self, interval_ms: int = 1000) -> None:
        if interval_ms < 1:
            raise ValueError(f"interval_ms must be >= 1, got {interval_ms}")
        self._interval_ms = interval_ms
        self._max_ts: int | None = None
        self._last_bucket: int | None = None

    def observe(self, ts_ms: int) -> int | None:
        """Feed the next event time; returns the heartbeat to send, if one is due."""
        if self._max_ts is None or ts_ms > self._max_ts:
            self._max_ts = ts_ms
        bucket = self._max_ts // self._interval_ms
        if self._last_bucket is not None and bucket <= self._last_bucket:
            return None
        self._last_bucket = bucket
        return self._max_ts
