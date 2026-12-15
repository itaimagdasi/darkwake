"""Batched, pipelined XADD to the shard streams (DESIGN §3.5).

Without pipelining every XADD is one network round trip, so throughput is capped at
1 / RTT (~5-10k msg/s even on localhost). A pipeline sends a whole batch in one write and
reads all replies at once: one round trip per ``batch_size`` messages.

``transaction=False``: we want batching, not atomicity. MULTI/EXEC would block Redis for
the whole batch and buys nothing here, because each XADD stands on its own.

Order: commands in a pipeline execute in the order they were queued, so per-vessel order
(and so per-shard order) is exactly the input order.

No MAXLEN trimming: it silently deletes entries that no consumer has read yet. Bounding
Redis memory is the job of lag-based backpressure (DESIGN §3.3), added with the consumer.
"""

import time
from collections.abc import Callable

import redis

from darkwake.domain.models import PositionReport
from darkwake.stream.codec import PAYLOAD_FIELD, encode_position, encode_watermark
from darkwake.stream.sharding import raw_stream, shard_for


def wall_clock_ms() -> int:
    return time.time_ns() // 1_000_000


class ShardedProducer:
    def __init__(
        self,
        client: redis.Redis,
        shard_count: int,
        batch_size: int = 200,
        wall_ms: Callable[[], int] = wall_clock_ms,
    ) -> None:
        if batch_size < 1:
            raise ValueError(f"batch_size must be >= 1, got {batch_size}")
        self._client = client
        self._shard_count = shard_count
        self._batch_size = batch_size
        self._wall_ms = wall_ms
        self._pending: list[tuple[str, bytes]] = []
        self._pending_watermarks = 0
        self.sent = 0  # position entries
        self.watermarks_sent = 0  # wm entries (K per heartbeat)
        self.flushes = 0

    def add(self, report: PositionReport) -> None:
        stream = raw_stream(shard_for(report.mmsi, self._shard_count))
        self._enqueue(stream, encode_position(report, self._wall_ms()))

    def add_watermark(self, ts_ms: int) -> None:
        """Heartbeat to *every* shard, so one with no traffic still sees event time move.

        Queued behind everything already added, so within each shard the heartbeat comes
        after every earlier fix: ``wm(t)`` is a promise about what has already been sent.
        """
        payload = encode_watermark(ts_ms)
        for shard in range(self._shard_count):
            self._pending_watermarks += 1  # before enqueue: it may flush, and must count this
            self._enqueue(raw_stream(shard), payload)

    def _enqueue(self, stream: str, payload: bytes) -> None:
        self._pending.append((stream, payload))
        if len(self._pending) >= self._batch_size:
            self.flush()

    def flush(self) -> int:
        """Send everything buffered in one round trip; returns how many entries were sent."""
        if not self._pending:
            return 0
        pipe = self._client.pipeline(transaction=False)
        for stream, payload in self._pending:
            pipe.xadd(stream, {PAYLOAD_FIELD: payload})
        pipe.execute()
        count = len(self._pending)
        self._pending.clear()
        self.sent += count - self._pending_watermarks
        self.watermarks_sent += self._pending_watermarks
        self._pending_watermarks = 0
        self.flushes += 1
        return count
