"""Tracker service: shard streams -> per-vessel detection -> PostGIS, with checkpoints.

Owning a shard (DESIGN §3.3 steps 1-3). With a :class:`LeaseStore` (N trackers):

    acquire     lease:shard:{k} + INCR epoch      fencing token; only up to the fair share
    restore     GET ckpt:shard:{k}                state after every acked entry
    recover     XAUTOCLAIM everything pending     whoever it was delivered to; processed first

and every ``lease_renew_ms`` the loop renews its leases (a failed renewal drops the shard and
its in-memory state at once), publishes its heartbeat, gives back shards above its fair
share and takes free ones below it. Without a lease store (``leases=None``) the tracker
statically owns every shard, as in Phase 1: it still bumps the epoch, so a second tracker
started on the same shards fences the first.

Per batch, in this order (the order *is* the correctness argument, §5.2):

    1. process          decode -> ShardProcessor per shard -> fixes + events, in memory
    2. write + COMMIT   one Postgres transaction: positions, then events, all idempotent
    3. publish          event notices to the ``events`` stream (at-least-once, keyed by id)
    4. checkpoint+XACK  one Lua script per shard: epoch check, SET checkpoint, XACK

Between 3 and 4 the slow samples (and each shard's moved watermark) also go to
``positions.slow`` for the rendezvous stage (§6.3), with the same at-least-once argument.

Crash before 2: nothing written, entries still pending, state rebuilt from the checkpoint.
Crash between 2 and 4: rows are in, entries still pending -> re-delivered -> re-processed
from the *old* checkpoint -> the same fixes and events -> ``ON CONFLICT`` / ``WHERE status
= 'OPEN'`` no-ops. Crash after 4: nothing pending, the checkpoint is the state. In every
case the result is the one an uninterrupted run gives (P3, P4).

A zombie (its lease expired, a newer owner holds a newer epoch) gets as far as step 3 with
the same idempotent writes, then fails step 4: it drops that shard and carries on with the
others. It cannot overwrite the new owner's checkpoint or ack its entries.

A failed batch is fatal for the process, on purpose: step 1 already moved the in-memory
state past the last checkpoint, so continuing would apply the batch twice. Restarting
reloads the checkpoint, which is the only state that matches what was acknowledged.

Entries at or before a shard's checkpointed ``last_id`` are acked without being processed:
their effects are already in the restored state (e.g. the group was rewound).
"""

import time
from collections.abc import Awaitable, Callable, Sequence
from dataclasses import dataclass, field
from itertools import islice

from sqlalchemy.ext.asyncio import AsyncConnection, AsyncEngine

from darkwake.config import Settings
from darkwake.db.events import write_events
from darkwake.db.positions import insert_positions
from darkwake.detectors.gap import BBox, GapConfig
from darkwake.detectors.spoof import SpoofConfig
from darkwake.domain.models import StoredFix
from darkwake.observability import metrics
from darkwake.observability.logging import get_logger
from darkwake.stream.checkpoint import (
    Checkpoint,
    CheckpointStore,
    FencedError,
    parse_entry_id,
)
from darkwake.stream.codec import PAYLOAD_FIELD, Watermark, decode_message
from darkwake.stream.consumer import Entry, ShardConsumer
from darkwake.stream.events import EventPublisher
from darkwake.stream.lease import LeaseStore, fair_share
from darkwake.stream.producer import wall_clock_ms
from darkwake.stream.sharding import stream_shard
from darkwake.stream.slow import SlowPublisher
from darkwake.tracking.processor import Effects, ProcessorConfig, ShardProcessor

type PositionSink = Callable[[AsyncConnection, Sequence[StoredFix]], Awaitable[int]]
type ProcessorFactory = Callable[[], ShardProcessor]

PAYLOAD_KEY = PAYLOAD_FIELD.encode()

# Wall-clock stamps of fixes still in flight, for the ingest->commit latency metric. Fixes the
# detectors drop or the sampler skips never come out, so the map is capped, oldest first.
INFLIGHT_MAX = 400_000

log = get_logger(__name__)


def processor_config(settings: Settings) -> ProcessorConfig:
    bbox = None if settings.replay_bbox is None else BBox(*settings.replay_bbox)
    return ProcessorConfig(
        allowed_lateness_ms=settings.allowed_lateness_ms,
        dedupe_window=settings.dedupe_window,
        sample_bucket_ms=settings.sample_bucket_ms,
        slow_interval_ms=settings.slow_interval_ms,
        slow_max_sog_kn=settings.slow_max_sog_kn,
        spoof=SpoofConfig(
            min_jump_km=settings.spoof_min_jump_km,
            vmax_kn=settings.spoof_vmax_kn,
            vmax_hsc_kn=settings.spoof_vmax_hsc_kn,
            confirmation=settings.spoof_confirmation,
            confirm_max_fixes=settings.spoof_confirm_max_fixes,
        ),
        gap=GapConfig(
            gap_ms=settings.gap_ms,
            track_min_fixes=settings.gap_track_min_fixes,
            track_window_ms=settings.gap_track_window_ms,
            min_sog_kn=settings.gap_min_sog_kn,
            edge_margin_km=settings.gap_edge_margin_km,
            bbox=bbox,
            coverage_min=settings.gap_coverage_min,
            use_coverage=settings.gap_coverage_mask,
        ),
    )


@dataclass
class TrackerStats:
    batches: int = 0
    entries: int = 0
    rows_sent: int = 0
    deadlettered: int = 0
    missing: int = 0  # deleted from the stream while pending: nothing left to process
    watermarks: int = 0
    skipped: int = 0  # at or before the checkpoint: already in the state, acked only
    restored: int = 0  # shards that started from a checkpoint
    acquired: int = 0  # shard leases taken (with a lease store)
    released: int = 0  # given back above the fair share
    lost: int = 0  # lease expired under us, or the checkpoint script said we were fenced
    claimed: int = 0  # entries recovered with XAUTOCLAIM when taking a shard
    events: int = 0  # emitted by the detectors (before idempotency)
    events_inserted: int = 0
    events_closed: int = 0
    events_noop: int = 0  # redeliveries / replays hitting ON CONFLICT or a closed row
    checkpoints: int = 0
    checkpoint_bytes: int = 0
    events_by_type: dict[str, int] = field(default_factory=dict)
    slow_samples: int = 0  # forwarded to positions.slow
    slow_watermarks: int = 0  # W_k advances forwarded to positions.slow


@dataclass
class _Shard:
    shard: int
    stream: str
    epoch: int
    processor: ShardProcessor
    last_id: str | None = None
    last_key: tuple[int, int] | None = None  # parsed ``last_id``, compared per entry
    forwarded_wm: int | None = None  # newest W_k sent to positions.slow (not checkpointed)

    def advance(self, entry_id: str) -> bool:
        """Move ``last_id`` to ``entry_id``; False if the entry is already in the state."""
        key = parse_entry_id(entry_id)
        if self.last_key is not None and key <= self.last_key:
            return False
        self.last_id, self.last_key = entry_id, key
        return True


class Tracker:
    def __init__(
        self,
        consumer: ShardConsumer,
        engine: AsyncEngine,
        checkpoints: CheckpointStore,
        processor_factory: ProcessorFactory,
        publisher: EventPublisher | None = None,
        sink: PositionSink = insert_positions,
        leases: LeaseStore | None = None,
        renew_ms: int = 5000,
        slow_publisher: SlowPublisher | None = None,
    ) -> None:
        self._consumer = consumer
        self._engine = engine
        self._checkpoints = checkpoints
        self._factory = processor_factory
        self._publisher = publisher
        self._slow_publisher = slow_publisher
        self._sink = sink
        self._leases = leases
        self._renew_s = renew_ms / 1000
        self._next_maintenance = 0.0
        self._shards: dict[str, _Shard] = {}
        self._ingested_ms: dict[tuple[int, int], int] = {}  # (mmsi, event ts) -> ingest_ms
        self.stats = TrackerStats()

    @property
    def owned_shards(self) -> list[int]:
        return sorted(s.shard for s in self._shards.values())

    def processor(self, shard: int) -> ShardProcessor:
        """The live state of one shard (tests and diagnostics)."""
        return next(s.processor for s in self._shards.values() if s.shard == shard)

    async def start(self) -> None:
        await self._consumer.ensure_groups()
        if self._leases is None:
            for stream in self._consumer.streams:
                epoch = await self._checkpoints.acquire(stream_shard(stream))
                await self._take(stream, epoch)
        else:
            await self._maintain()

    async def _take(self, stream: str, epoch: int) -> None:
        """Restore a shard we now own, then process what was pending on it."""
        shard = stream_shard(stream)
        state = _Shard(shard, stream, epoch, self._factory())
        checkpoint = await self._checkpoints.load(shard)
        if checkpoint is not None:
            state.processor.restore(checkpoint.state)
            if checkpoint.last_id is not None:
                state.advance(checkpoint.last_id)
            self.stats.restored += 1
        self._shards[stream] = state
        metrics.SHARDS_OWNED.set(len(self._shards))
        pending = await self._consumer.assign(stream)
        self.stats.claimed += len(pending)
        log.info(
            "shard_started",
            shard=shard,
            epoch=epoch,
            restored=checkpoint is not None,
            last_id=state.last_id,
            claimed=len(pending),
        )
        if pending:
            await self.process_batch(pending)

    def _drop(self, stream: str, reason: str) -> None:
        """Forget a shard: stop reading it and discard its state (the checkpoint is the truth)."""
        self._shards.pop(stream)
        self._consumer.unassign(stream)
        metrics.SHARDS_OWNED.set(len(self._shards))
        log.warning("shard_dropped", shard=stream_shard(stream), reason=reason)

    async def _maintain(self) -> None:
        """Heartbeat, renew, rebalance. Runs between batches, so no shard is mid-batch."""
        leases = self._leases
        if leases is None:
            return
        self._next_maintenance = time.monotonic() + self._renew_s
        await leases.heartbeat()
        for stream in list(self._shards):
            if not await leases.renew(stream_shard(stream)):
                self.stats.lost += 1
                metrics.LEASE_EVENTS.labels("lost").inc()
                self._drop(stream, "lease_lost")
        share = fair_share(len(self._consumer.streams), await leases.live_workers())
        # Over the share (a worker joined): give back the highest shards. Between batches
        # every delivered entry is acked, so the next owner starts from the checkpoint.
        for stream in sorted(self._shards, key=stream_shard, reverse=True)[
            : max(0, len(self._shards) - share)
        ]:
            await leases.release(stream_shard(stream))
            self.stats.released += 1
            metrics.LEASE_EVENTS.labels("released").inc()
            self._drop(stream, "released_over_fair_share")
        for stream in self._consumer.streams:
            if len(self._shards) >= share:
                break
            if stream in self._shards:
                continue
            epoch = await leases.acquire(stream_shard(stream))
            if epoch is not None:
                self.stats.acquired += 1
                metrics.LEASE_EVENTS.labels("acquired").inc()
                await self._take(stream, epoch)

    async def release_all(self) -> None:
        """Graceful stop: give every lease and the heartbeat back so the others take over now."""
        if self._leases is None:
            return
        for stream in list(self._shards):
            await self._leases.release(stream_shard(stream))
            self._drop(stream, "stopped")
        await self._leases.forget()

    async def process_batch(self, entries: Sequence[Entry]) -> None:
        started = time.perf_counter()
        effects = Effects()
        to_ack: dict[str, list[str]] = {}
        for entry in entries:
            shard = self._shards[entry.stream]
            to_ack.setdefault(entry.stream, []).append(entry.entry_id)
            if not shard.advance(entry.entry_id):
                self.stats.skipped += 1
                continue
            await self._apply(shard, entry, effects)
        await self._commit(effects, [self._shards[s] for s in to_ack], to_ack)
        self.stats.batches += 1
        self.stats.entries += len(entries)
        metrics.BATCHES.inc()
        metrics.ENTRIES.inc(len(entries))
        metrics.BATCH_SECONDS.observe(time.perf_counter() - started)
        log.debug(
            "batch_committed",
            entries=len(entries),
            positions=len(effects.positions),
            events=len(effects.events),
        )

    async def drain(self) -> None:
        """End of a finite input: flush every shard's buffers and checkpoint the result."""
        effects = Effects()
        for shard in self._shards.values():
            shard.processor.drain(effects)
        await self._commit(effects, list(self._shards.values()), {})

    async def run(self, stop_when_idle: bool = False) -> TrackerStats:
        """Consume until cancelled, or (``stop_when_idle``) until a read comes back empty.

        ``stop_when_idle`` declares the input finite (replay, tests), so the end drains.
        """
        await self.start()
        while True:
            if self._leases is not None and time.monotonic() >= self._next_maintenance:
                await self._maintain()
            entries = await self._consumer.read()
            if not entries:
                if stop_when_idle:
                    await self.drain()
                    return self.stats
                continue
            await self.process_batch(entries)

    # ------------------------------------------------------------------ internals

    async def _apply(self, shard: _Shard, entry: Entry, effects: Effects) -> None:
        if entry.fields is None:
            self.stats.missing += 1
            log.warning("entry_missing", shard=shard.shard, entry_id=entry.entry_id)
            return
        try:
            decoded = decode_message(entry.fields[PAYLOAD_KEY])
        except (KeyError, TypeError, ValueError) as exc:  # pydantic/orjson errors are ValueErrors
            # Deterministic failure: retrying the same bytes can never succeed.
            await self._consumer.deadletter(entry, repr(exc))
            log.warning(
                "entry_deadlettered", shard=shard.shard, entry_id=entry.entry_id, error=repr(exc)
            )
            self.stats.deadlettered += 1
            metrics.DEADLETTERED.inc()
            return
        if isinstance(decoded, Watermark):
            self.stats.watermarks += 1
            shard.processor.on_watermark(decoded.ts_ms, effects)
        else:
            report, ingest_ms = decoded
            self._ingested_ms[(report.mmsi, report.ts_ms)] = ingest_ms
            shard.processor.on_position(report, effects)

    async def _forward_slow(self, effects: Effects, shards: Sequence[_Shard]) -> None:
        """Send the slow samples, then each moved ``W_k`` (after the samples it covers)."""
        if self._slow_publisher is None:
            return
        moved: list[tuple[_Shard, int]] = []
        for shard in shards:
            w = shard.processor.watermark_ms
            if w is not None and (shard.forwarded_wm is None or w > shard.forwarded_wm):
                moved.append((shard, w))
        await self._slow_publisher.publish(effects.slow, [(s.shard, w) for s, w in moved])
        for shard, w in moved:
            shard.forwarded_wm = w
        self.stats.slow_samples += len(effects.slow)
        self.stats.slow_watermarks += len(moved)

    async def _commit(
        self, effects: Effects, shards: Sequence[_Shard], to_ack: dict[str, list[str]]
    ) -> None:
        checkpoints_before = self.stats.checkpoints
        if effects:
            async with self._engine.begin() as conn:  # commits on exit, rolls back on raise
                if effects.positions:
                    sent = await self._sink(conn, effects.positions)
                    self.stats.rows_sent += sent
                    metrics.ROWS_SENT.inc(sent)
                writes = await write_events(conn, effects.events)
            self.stats.events_inserted += writes.inserted
            self.stats.events_closed += writes.closed
            self.stats.events_noop += writes.noop
            self._observe_latency(effects.positions)
        for event in effects.events:
            self.stats.events += 1
            metrics.EVENTS.labels(event.type.value, event.status.value).inc()
            name = f"{event.type.value}/{event.status.value}"
            self.stats.events_by_type[name] = self.stats.events_by_type.get(name, 0) + 1
            log.info(
                "anomaly",
                key=event.key,
                type=event.type.value,
                status=event.status.value,
                mmsi=event.mmsi,
                score=round(event.score, 3),
            )
        if self._publisher is not None:
            await self._publisher.publish(effects.events)  # after COMMIT, before XACK
        await self._forward_slow(effects, shards)
        for shard in shards:
            checkpoint = Checkpoint(shard.epoch, shard.last_id, shard.processor.snapshot())
            began = time.perf_counter()
            try:
                await self._checkpoints.commit(
                    shard.shard, shard.epoch, checkpoint, to_ack.get(shard.stream, [])
                )
            except FencedError:
                self.stats.lost += 1
                metrics.LEASE_EVENTS.labels("lost").inc()
                self._drop(shard.stream, "fenced")
                continue
            metrics.CHECKPOINT_SECONDS.observe(time.perf_counter() - began)
            self.stats.checkpoints += 1
        metrics.CHECKPOINTS.inc(self.stats.checkpoints - checkpoints_before)
        metrics.CHECKPOINT_BYTES.inc(self._checkpoints.bytes_written - self.stats.checkpoint_bytes)
        self.stats.checkpoint_bytes = self._checkpoints.bytes_written

    def _observe_latency(self, fixes: Sequence[StoredFix]) -> None:
        """Ingest->commit wall time of every fix just committed (the reorder wait included)."""
        now = wall_clock_ms()
        for fix in fixes:
            stamp = self._ingested_ms.pop((fix.report.mmsi, fix.report.ts_ms), None)
            if stamp is not None:
                metrics.INGEST_TO_COMMIT.observe(max(0, now - stamp) / 1000)
        if len(self._ingested_ms) > INFLIGHT_MAX:
            for key in list(islice(self._ingested_ms, INFLIGHT_MAX // 2)):
                del self._ingested_ms[key]


async def run_tracker(
    consumer: ShardConsumer,
    engine: AsyncEngine,
    config: ProcessorConfig | None = None,
    publisher: EventPublisher | None = None,
    sink: PositionSink = insert_positions,
    stop_when_idle: bool = False,
    leases: LeaseStore | None = None,
    renew_ms: int = 5000,
    slow_publisher: SlowPublisher | None = None,
) -> TrackerStats:
    """Wire a :class:`Tracker` with checkpoints on the consumer's own Redis and group."""
    cfg = config or ProcessorConfig()
    tracker = Tracker(
        consumer,
        engine,
        CheckpointStore(consumer.client, consumer.group),
        lambda: ShardProcessor(cfg),
        publisher,
        sink,
        leases,
        renew_ms,
        slow_publisher,
    )
    stats = await tracker.run(stop_when_idle)
    if stop_when_idle:  # a finite input is done: hand the shards back (a crash never gets here)
        await tracker.release_all()
    return stats
