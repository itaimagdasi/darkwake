"""The rendezvous stage's clock: ``W_global = min over all shards of W_k`` (DESIGN §3.4).

Each tracker forwards its shard watermark into ``positions.slow``, *after* the slow samples
that watermark covers. Within one shard the stream keeps that order, so once ``W_k`` has
arrived, every sample of shard ``k`` with event time ``<= W_k`` has arrived too. The minimum
over shards is then a safe claim: *no shard will still send a sample at or before it*. The
stage acts on a tick only once ``W_global`` has passed it, whatever order the shards' entries
were interleaved in.

``None`` until **every** shard has reported: a shard that never spoke (no owner, or not
started yet) could still hold samples from the past, so the clock waits for it rather than
guessing. This is the idle-shard problem seen from the other side; the ingestor's ``wm``
heartbeats are what make a shard with no vessels report at all.

Each ``W_k`` only moves forward (``max``), so a duplicate or re-ordered watermark entry, as
at-least-once delivery produces after a crash or a takeover, changes nothing.

Pure: no I/O, no clock.
"""

from darkwake.tracking.snapshot import Snapshot


class GlobalWatermark:
    def __init__(self, shard_count: int) -> None:
        if shard_count < 1:
            raise ValueError("shard_count must be >= 1")
        self.shard_count = shard_count
        self._shards: dict[int, int] = {}

    @property
    def value(self) -> int | None:
        if len(self._shards) < self.shard_count:
            return None
        return min(self._shards.values())

    @property
    def reported(self) -> int:
        return len(self._shards)

    def shard(self, shard: int) -> int | None:
        return self._shards.get(shard)

    def observe(self, shard: int, ts_ms: int) -> int | None:
        """Record ``W_k``; returns the new ``W_global`` (``None`` while a shard is missing)."""
        if not 0 <= shard < self.shard_count:
            raise ValueError(f"shard {shard} outside 0..{self.shard_count - 1}")
        current = self._shards.get(shard)
        if current is None or ts_ms > current:
            self._shards[shard] = ts_ms
        return self.value

    # ------------------------------------------------------------------ checkpoint (§5.2)

    def snapshot(self) -> Snapshot:
        return [[shard, ts] for shard, ts in sorted(self._shards.items())]

    def restore(self, data: Snapshot) -> None:
        self._shards = {int(shard): int(ts) for shard, ts in data}
