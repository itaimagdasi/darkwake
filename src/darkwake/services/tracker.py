"""Tracker service: shard streams -> per-vessel detection -> PostGIS, with checkpoints.

On start, per shard (DESIGN §3.3 steps 1-2, static ownership until slice 3.1):

    take the shard     INCR epoch:shard:{k}           our fencing token
    restore            GET  ckpt:shard:{k}            state after every acked entry

Per batch, in this order (the order *is* the correctness argument, §5.2):

    1. process          decode -> ShardProcessor per shard -> fixes + events, in memory
    2. write + COMMIT   one Postgres transaction: positions, then events, all idempotent
    3. publish          event notices to the ``events`` stream (at-least-once, keyed by id)
    4. checkpoint+XACK  one Lua script per shard: epoch check, SET checkpoint, XACK

Crash before 2: nothing written, entries still pending, state rebuilt from the checkpoint.
Crash between 2 and 4: rows are in, entries still pending -> re-delivered -> re-processed
from the *old* checkpoint -> the same fixes and events -> ``ON CONFLICT`` / ``WHERE status
= 'OPEN'`` no-ops. Crash after 4: nothing pending, the checkpoint is the state. In every
case the result is the one an uninterrupted run gives (P3, P4).

A failed batch is fatal for the process, on purpose: step 1 already moved the in-memory
state past the last checkpoint, so continuing would apply the batch twice. Restarting
reloads the checkpoint, which is the only state that matches what was acknowledged.

Entries at or before a shard's checkpointed ``last_id`` are acked without being processed:
their effects are already in the restored state (e.g. the group was rewound).
"""

from collections.abc import Awaitable, Callable, Sequence
from dataclasses import dataclass, field

from sqlalchemy.ext.asyncio import AsyncConnection, AsyncEngine

from darkwake.config import Settings
from darkwake.db.events import write_events
from darkwake.db.positions import insert_positions
from darkwake.detectors.gap import BBox, GapConfig
from darkwake.detectors.spoof import SpoofConfig
from darkwake.domain.models import StoredFix
from darkwake.observability.logging import get_logger
from darkwake.stream.checkpoint import Checkpoint, CheckpointStore, parse_entry_id
from darkwake.stream.codec import PAYLOAD_FIELD, Watermark, decode_message
from darkwake.stream.consumer import Entry, ShardConsumer
from darkwake.stream.events import EventPublisher
from darkwake.stream.sharding import stream_shard
from darkwake.tracking.processor import Effects, ProcessorConfig, ShardProcessor

type PositionSink = Callable[[AsyncConnection, Sequence[StoredFix]], Awaitable[int]]
type ProcessorFactory = Callable[[], ShardProcessor]

PAYLOAD_KEY = PAYLOAD_FIELD.encode()

log = get_logger(__name__)


def processor_config(settings: Settings) -> ProcessorConfig:
    bbox = None if settings.replay_bbox is None else BBox(*settings.replay_bbox)
    return ProcessorConfig(
        allowed_lateness_ms=settings.allowed_lateness_ms,
        dedupe_window=settings.dedupe_window,
        sample_bucket_ms=settings.sample_bucket_ms,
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
    events: int = 0  # emitted by the detectors (before idempotency)
    events_inserted: int = 0
    events_closed: int = 0
    events_noop: int = 0  # redeliveries / replays hitting ON CONFLICT or a closed row
    checkpoints: int = 0
    checkpoint_bytes: int = 0
    events_by_type: dict[str, int] = field(default_factory=dict)


@dataclass
class _Shard:
    shard: int
    stream: str
    epoch: int
    processor: ShardProcessor
    last_id: str | None = None
    last_key: tuple[int, int] | None = None  # parsed ``last_id``, compared per entry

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
    ) -> None:
        self._consumer = consumer
        self._engine = engine
        self._checkpoints = checkpoints
        self._factory = processor_factory
        self._publisher = publisher
        self._sink = sink
        self._shards: dict[str, _Shard] = {}
        self.stats = TrackerStats()

    def processor(self, shard: int) -> ShardProcessor:
        """The live state of one shard (tests and diagnostics)."""
        return next(s.processor for s in self._shards.values() if s.shard == shard)

    async def start(self) -> None:
        await self._consumer.ensure_groups()
        for stream in self._consumer.streams:
            shard = stream_shard(stream)
            epoch = await self._checkpoints.acquire(shard)
            state = _Shard(shard, stream, epoch, self._factory())
            checkpoint = await self._checkpoints.load(shard)
            if checkpoint is not None:
                state.processor.restore(checkpoint.state)
                if checkpoint.last_id is not None:
                    state.advance(checkpoint.last_id)
                self.stats.restored += 1
            log.info(
                "shard_started",
                shard=shard,
                epoch=epoch,
                restored=checkpoint is not None,
                last_id=state.last_id,
            )
            self._shards[stream] = state

    async def process_batch(self, entries: Sequence[Entry]) -> None:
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
            return
        if isinstance(decoded, Watermark):
            self.stats.watermarks += 1
            shard.processor.on_watermark(decoded.ts_ms, effects)
        else:
            shard.processor.on_position(decoded[0], effects)

    async def _commit(
        self, effects: Effects, shards: Sequence[_Shard], to_ack: dict[str, list[str]]
    ) -> None:
        if effects:
            async with self._engine.begin() as conn:  # commits on exit, rolls back on raise
                if effects.positions:
                    self.stats.rows_sent += await self._sink(conn, effects.positions)
                writes = await write_events(conn, effects.events)
            self.stats.events_inserted += writes.inserted
            self.stats.events_closed += writes.closed
            self.stats.events_noop += writes.noop
        for event in effects.events:
            self.stats.events += 1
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
        for shard in shards:
            checkpoint = Checkpoint(shard.epoch, shard.last_id, shard.processor.snapshot())
            await self._checkpoints.commit(
                shard.shard, shard.epoch, checkpoint, to_ack.get(shard.stream, [])
            )
            self.stats.checkpoints += 1
        self.stats.checkpoint_bytes = self._checkpoints.bytes_written


async def run_tracker(
    consumer: ShardConsumer,
    engine: AsyncEngine,
    config: ProcessorConfig | None = None,
    publisher: EventPublisher | None = None,
    sink: PositionSink = insert_positions,
    stop_when_idle: bool = False,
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
    )
    return await tracker.run(stop_when_idle)
