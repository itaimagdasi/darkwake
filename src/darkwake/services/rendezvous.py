"""Rendezvous service: ``positions.slow`` -> pair detector -> PostGIS (DESIGN §6.3, D4).

The one stage keyed by *space*. Trackers repartition their slow vessels' fixes into
``positions.slow`` because A and B usually live on different shards; this single instance
(consumer group ``rdv``) sees them all.

Per batch, the tracker's order (§5.2) with the stage's own state in place of a shard's:

    1. process          decode -> ``RendezvousDetector`` -> events + anchor fixes, in memory
    2. write + COMMIT   one Postgres transaction: anchor positions, then events, idempotent
    3. publish          event notices to the ``events`` stream (at-least-once, keyed by id)
    4. checkpoint+XACK  one Lua script: epoch check, SET ``ckpt:rdv``, XACK

The same crash-window table applies: a crash before 2 loses nothing (the batch is pending),
between 2 and 4 re-runs the batch from the old checkpoint into the same idempotent rows, after
4 the checkpoint is the state. A failed batch is fatal for the process for the same reason as
in the tracker: the in-memory state already moved past the last checkpoint.

Single instance, so no lease: starting a second one bumps ``epoch:rdv`` and fences the first
(``FencedError``: it stops, it does not retry). On start it restores ``ckpt:rdv`` and takes
back everything pending on the stream with XAUTOCLAIM (min-idle 0), like a tracker taking a
shard. Entries at or before the checkpointed ``last_id`` are acked without being processed.

Anchors (D5 rule 3): each vessel's sample at OPEN and at CLOSE is written in the same
transaction as the event, as ``kind = 'ANCHOR'``.
"""

import time
from collections.abc import Sequence
from dataclasses import dataclass, field

from sqlalchemy.ext.asyncio import AsyncEngine

from darkwake.config import Settings
from darkwake.db.events import write_events
from darkwake.db.positions import insert_positions
from darkwake.detectors.rendezvous import (
    PairClosed,
    PairOpened,
    PortMask,
    RendezvousConfig,
    RendezvousDetector,
)
from darkwake.detectors.rendezvous_events import rendezvous_close_event, rendezvous_open_event
from darkwake.domain.models import PositionKind, StoredFix
from darkwake.observability import metrics
from darkwake.observability.logging import get_logger
from darkwake.services.tracker import PositionSink
from darkwake.stream.checkpoint import Checkpoint, FencedError, StageCheckpointStore, parse_entry_id
from darkwake.stream.codec import PAYLOAD_FIELD, ShardWatermark, decode_slow_message
from darkwake.stream.consumer import Entry, ShardConsumer
from darkwake.stream.events import EventPublisher
from darkwake.stream.slow import SLOW_STREAM
from darkwake.tracking.processor import Effects

PAYLOAD_KEY = PAYLOAD_FIELD.encode()

log = get_logger(__name__)


def rendezvous_config(settings: Settings) -> RendezvousConfig:
    return RendezvousConfig(
        d_km=settings.rdv_d_km,
        t_min_ms=settings.rdv_t_min_ms,
        tick_ms=settings.rdv_tick_ms,
        stale_ms=settings.rdv_stale_ms,
        close_stale_ms=settings.rdv_close_stale_ms,
        close_factor=settings.rdv_close_factor,
        close_ticks=settings.rdv_close_ticks,
        use_hysteresis=settings.rdv_hysteresis,
    )


@dataclass
class RendezvousStats:
    batches: int = 0
    entries: int = 0
    samples: int = 0
    watermarks: int = 0
    deadlettered: int = 0
    missing: int = 0
    skipped: int = 0  # at or before the checkpoint: already in the state, acked only
    claimed: int = 0
    restored: bool = False
    opened: int = 0
    closed: int = 0
    events_noop: int = 0  # redeliveries hitting ON CONFLICT or a closed row
    rows_sent: int = 0
    checkpoints: int = 0
    checkpoint_bytes: int = 0
    by_type: dict[str, int] = field(default_factory=dict)


class RendezvousService:
    def __init__(
        self,
        consumer: ShardConsumer,
        engine: AsyncEngine,
        checkpoints: StageCheckpointStore,
        detector: RendezvousDetector,
        publisher: EventPublisher | None = None,
        sink: PositionSink = insert_positions,
    ) -> None:
        self._consumer = consumer
        self._engine = engine
        self._checkpoints = checkpoints
        self._detector = detector
        self._publisher = publisher
        self._sink = sink
        self._config = detector.config
        self._epoch = 0
        self._last_id: str | None = None
        self._last_key: tuple[int, int] | None = None
        self.stats = RendezvousStats()

    @property
    def detector(self) -> RendezvousDetector:
        return self._detector

    async def start(self) -> None:
        await self._consumer.ensure_groups()
        self._epoch = await self._checkpoints.acquire()
        checkpoint = await self._checkpoints.load()
        if checkpoint is not None:
            self._detector.restore(checkpoint.state)
            if checkpoint.last_id is not None:
                self._advance(checkpoint.last_id)
            self.stats.restored = True
        pending = await self._consumer.assign(SLOW_STREAM)
        self.stats.claimed = len(pending)
        log.info(
            "rendezvous_started",
            epoch=self._epoch,
            restored=checkpoint is not None,
            last_id=self._last_id,
            claimed=len(pending),
        )
        if pending:
            await self.process_batch(pending)

    def _advance(self, entry_id: str) -> bool:
        key = parse_entry_id(entry_id)
        if self._last_key is not None and key <= self._last_key:
            return False
        self._last_id, self._last_key = entry_id, key
        return True

    async def run(self, stop_when_idle: bool = False) -> RendezvousStats:
        """Consume until cancelled, or (``stop_when_idle``) until a read comes back empty.

        No ``drain``: the stage's clock is the global watermark, and no "end of time"
        watermark is ever invented (§4). Pairs still open at the end of a finite input stay
        OPEN, which is the truth: we have not seen them part.
        """
        await self.start()
        while True:
            entries = await self._consumer.read()
            if not entries:
                if stop_when_idle:
                    return self.stats
                continue
            await self.process_batch(entries)

    async def process_batch(self, entries: Sequence[Entry]) -> None:
        started = time.perf_counter()
        effects = Effects()
        ids: list[str] = []
        for entry in entries:
            ids.append(entry.entry_id)
            if not self._advance(entry.entry_id):
                self.stats.skipped += 1
                continue
            await self._apply(entry, effects)
        await self._commit(effects, ids)
        self.stats.batches += 1
        self.stats.entries += len(entries)
        metrics.RENDEZVOUS_ENTRIES.inc(len(entries))
        metrics.RENDEZVOUS_TICK_SECONDS.observe(time.perf_counter() - started)

    async def _apply(self, entry: Entry, effects: Effects) -> None:
        if entry.fields is None:
            self.stats.missing += 1
            log.warning("entry_missing", entry_id=entry.entry_id)
            return
        try:
            message = decode_slow_message(entry.fields[PAYLOAD_KEY])
        except (KeyError, TypeError, ValueError) as exc:
            await self._consumer.deadletter(entry, repr(exc))
            log.warning("entry_deadlettered", entry_id=entry.entry_id, error=repr(exc))
            self.stats.deadlettered += 1
            return
        if isinstance(message, ShardWatermark):
            self.stats.watermarks += 1
            for out in self._detector.on_watermark(message.shard, message.ts_ms):
                self._output(out, effects)
        else:
            self.stats.samples += 1
            self._detector.on_sample(message)

    def _output(self, out: PairOpened | PairClosed, effects: Effects) -> None:
        if isinstance(out, PairOpened):
            self.stats.opened += 1
            effects.events.append(rendezvous_open_event(out, self._config))
        else:
            self.stats.closed += 1
            effects.events.append(rendezvous_close_event(out, self._config))
        # D5 rule 3: each vessel's sample at OPEN / CLOSE, stored with the event.
        effects.positions.append(StoredFix(out.a, PositionKind.ANCHOR))
        effects.positions.append(StoredFix(out.b, PositionKind.ANCHOR))

    async def _commit(self, effects: Effects, entry_ids: list[str]) -> None:
        if effects:
            async with self._engine.begin() as conn:
                if effects.positions:
                    self.stats.rows_sent += await self._sink(conn, effects.positions)
                writes = await write_events(conn, effects.events)
            self.stats.events_noop += writes.noop
        for event in effects.events:
            name = f"{event.type.value}/{event.status.value}"
            self.stats.by_type[name] = self.stats.by_type.get(name, 0) + 1
            metrics.EVENTS.labels(event.type.value, event.status.value).inc()
            log.info(
                "anomaly",
                key=event.key,
                type=event.type.value,
                status=event.status.value,
                mmsi=event.mmsi,
                other_mmsi=event.other_mmsi,
                score=round(event.score, 3),
            )
        if self._publisher is not None:
            await self._publisher.publish(effects.events)  # after COMMIT, before XACK
        checkpoint = Checkpoint(self._epoch, self._last_id, self._detector.snapshot())
        try:
            await self._checkpoints.commit(self._epoch, checkpoint, entry_ids)
        except FencedError:
            log.error("rendezvous_fenced", epoch=self._epoch)
            raise  # another instance owns the stage: stop, never retry
        self.stats.checkpoints += 1
        self.stats.checkpoint_bytes = self._checkpoints.bytes_written


async def run_rendezvous(
    consumer: ShardConsumer,
    engine: AsyncEngine,
    shard_count: int,
    config: RendezvousConfig | None = None,
    publisher: EventPublisher | None = None,
    stop_when_idle: bool = False,
    ports: PortMask | None = None,
) -> RendezvousStats:
    """Wire a :class:`RendezvousService` with its checkpoint on the consumer's own Redis."""
    detector = RendezvousDetector(config or RendezvousConfig(), shard_count)
    if ports is not None:
        detector.ports = ports
    service = RendezvousService(
        consumer,
        engine,
        StageCheckpointStore(consumer.client, consumer.group, SLOW_STREAM),
        detector,
        publisher,
    )
    return await service.run(stop_when_idle)
