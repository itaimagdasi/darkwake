"""Tracker service, Phase 1 walking skeleton: shard streams -> PostGIS.

Per batch, in this order (the order *is* the correctness argument):

    1. decode           undecodable entries -> dead-letter stream
    2. write + COMMIT   one transaction for the whole batch, idempotent on (mmsi, ts)
    3. XACK             only now are the entries removed from our PEL

Crash before 3 -> the entries are still pending -> re-delivered on restart -> rewritten as
no-ops. Ack before commit would be the opposite trade: a crash in between loses data.

Detectors, vessel state and checkpoints slot in between 1 and 2 in Phase 2.
"""

from collections.abc import Awaitable, Callable, Sequence
from dataclasses import dataclass

from sqlalchemy.ext.asyncio import AsyncConnection, AsyncEngine

from darkwake.db.positions import insert_positions
from darkwake.domain.models import PositionReport
from darkwake.observability.logging import get_logger
from darkwake.stream.codec import PAYLOAD_FIELD, Watermark, decode_message
from darkwake.stream.consumer import Entry, ShardConsumer
from darkwake.stream.sharding import stream_shard

type PositionSink = Callable[[AsyncConnection, Sequence[PositionReport]], Awaitable[int]]

PAYLOAD_KEY = PAYLOAD_FIELD.encode()

log = get_logger(__name__)


@dataclass
class TrackerStats:
    batches: int = 0
    entries: int = 0
    rows_sent: int = 0
    deadlettered: int = 0
    missing: int = 0  # deleted from the stream while pending: nothing left to process
    watermarks: int = 0  # heartbeats: acked, not yet fed to the pipeline (needs checkpoints, 2.5)


async def process_batch(
    entries: Sequence[Entry],
    consumer: ShardConsumer,
    engine: AsyncEngine,
    sink: PositionSink,
    stats: TrackerStats,
) -> None:
    reports: list[PositionReport] = []
    for entry in entries:
        if entry.fields is None:
            stats.missing += 1
            log.warning("entry_missing", shard=stream_shard(entry.stream), entry_id=entry.entry_id)
            continue
        try:
            decoded = decode_message(entry.fields[PAYLOAD_KEY])
        except (KeyError, TypeError, ValueError) as exc:  # pydantic/orjson errors are ValueErrors
            # Deterministic failure: retrying the same bytes can never succeed.
            await consumer.deadletter(entry, repr(exc))
            log.warning(
                "entry_deadlettered",
                shard=stream_shard(entry.stream),
                entry_id=entry.entry_id,
                error=repr(exc),
            )
            stats.deadlettered += 1
            continue
        if isinstance(decoded, Watermark):
            stats.watermarks += 1  # nothing to store; acked with the batch
            continue
        reports.append(decoded[0])

    if reports:
        async with engine.begin() as conn:  # commits on exit, rolls back on exception
            stats.rows_sent += await sink(conn, reports)
    await consumer.ack(entries)  # after the commit, never before
    stats.batches += 1
    stats.entries += len(entries)
    log.debug("batch_committed", entries=len(entries), decoded=len(reports))


async def run_tracker(
    consumer: ShardConsumer,
    engine: AsyncEngine,
    sink: PositionSink = insert_positions,
    stop_when_idle: bool = False,
) -> TrackerStats:
    """Consume until cancelled, or (``stop_when_idle``) until a read comes back empty."""
    stats = TrackerStats()
    await consumer.ensure_groups()
    while True:
        entries = await consumer.read()
        if not entries:
            if stop_when_idle:
                return stats
            continue
        await process_batch(entries, consumer, engine, sink, stats)
