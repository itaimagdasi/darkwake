"""Slice 1.3: shard streams -> tracker -> PostGIS, with at-least-once delivery.

Each test is one claim from DESIGN §5.2 ("crash windows"), checked against real Redis
and real PostGIS.
"""

import asyncio
import json
from collections.abc import Sequence
from pathlib import Path

import pytest
import redis
import redis.asyncio as aioredis
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncConnection, AsyncEngine

from darkwake.db.positions import insert_positions
from darkwake.domain.models import StoredFix
from darkwake.ingest.replay_clock import ReplayClock
from darkwake.ingest.runner import run_ingest
from darkwake.observability.logging import configure_logging
from darkwake.services.tracker import PositionSink, TrackerStats, run_tracker
from darkwake.stream.consumer import DEADLETTER_STREAM, GROUP, ShardConsumer
from darkwake.stream.producer import ShardedProducer
from darkwake.stream.sharding import raw_stream

pytestmark = pytest.mark.integration

FIXTURE = Path(__file__).resolve().parents[1] / "fixtures" / "mini.csv"
K = 8
STREAMS = [raw_stream(k) for k in range(K)]
ACCEPTED = 3790
# Counted with plain `csv` (not our parser) among accepted rows. DMA's exact duplicates and
# same-second repeats collapse onto the primary key: 2,022 distinct fixes. D5 stores the
# first of each vessel's 10 s event-time bucket: 499 distinct (mmsi, bucket). The fixture has
# no event, glitch or late fix, so there are no other rows.
DISTINCT_FIXES = 2022
EXPECTED_ROWS = 499


def ingest_fixture(client: redis.Redis, times: int = 1) -> None:
    for _ in range(times):
        producer = ShardedProducer(client, shard_count=K)
        with FIXTURE.open(encoding="utf-8", newline="") as fh:
            run_ingest(fh, producer, ReplayClock(None))


async def track(
    client: aioredis.Redis,
    engine: AsyncEngine,
    consumer_name: str = "tracker-test",
    sink: PositionSink = insert_positions,
) -> TrackerStats:
    consumer = ShardConsumer(client, STREAMS, consumer_name, count=100, block_ms=100)
    return await run_tracker(consumer, engine, sink=sink, stop_when_idle=True)


async def row_count(engine: AsyncEngine) -> int:
    async with engine.connect() as conn:
        return int(await conn.scalar(text("SELECT count(*) FROM positions")) or 0)


async def pending(client: aioredis.Redis) -> int:
    total = 0
    for stream in STREAMS:
        info = await client.xpending(stream, GROUP)
        total += int(info["pending"])
    return total


async def test_fixture_lands_as_exactly_the_distinct_fixes(
    redis_sync: redis.Redis, redis_async: aioredis.Redis, engine: AsyncEngine
) -> None:
    await asyncio.to_thread(ingest_fixture, redis_sync)

    stats = await track(redis_async, engine)

    assert stats.entries == ACCEPTED
    assert await row_count(engine) == EXPECTED_ROWS
    assert await pending(redis_async) == 0  # everything acked


async def test_every_message_delivered_twice_changes_nothing(
    redis_sync: redis.Redis, redis_async: aioredis.Redis, engine: AsyncEngine
) -> None:
    # Ingest re-run: every message is in the streams twice.
    await asyncio.to_thread(ingest_fixture, redis_sync, 2)

    stats = await track(redis_async, engine)

    assert stats.entries == 2 * ACCEPTED
    # What the first pass stored is unchanged. The second pass is older than the watermark,
    # and dedupe's memory is bounded, so its repeats come back as LATE: stored as evidence
    # of disorder (D5 rule 4), and the only new rows. Only LATE rows may appear.
    async with engine.connect() as conn:
        result = await conn.execute(text("SELECT kind::text, count(*) FROM positions GROUP BY 1"))
        by_kind: dict[str, int] = {str(k): int(n) for k, n in result.all()}
    assert by_kind.pop("SAMPLED") == EXPECTED_ROWS
    assert set(by_kind) <= {"LATE"}
    assert by_kind.get("LATE", 0) <= DISTINCT_FIXES - EXPECTED_ROWS


async def test_reprocessing_the_whole_stream_changes_nothing(
    redis_sync: redis.Redis, redis_async: aioredis.Redis, engine: AsyncEngine
) -> None:
    await asyncio.to_thread(ingest_fixture, redis_sync)
    await track(redis_async, engine)
    # Rewind the group to the beginning: the tracker sees every entry a second time.
    for stream in STREAMS:
        await redis_async.xgroup_setid(stream, GROUP, id="0")

    stats = await track(redis_async, engine)

    assert stats.entries == ACCEPTED
    assert await row_count(engine) == EXPECTED_ROWS


class CrashAfter:
    """A sink that commits ``ok_batches`` batches, then dies like a killed process."""

    def __init__(self, ok_batches: int) -> None:
        self.ok_batches = ok_batches

    async def __call__(self, conn: AsyncConnection, reports: Sequence[StoredFix]) -> int:
        if self.ok_batches == 0:
            raise ConnectionError("simulated crash before commit")
        self.ok_batches -= 1
        return await insert_positions(conn, reports)


async def test_crash_before_commit_keeps_entries_pending_and_restart_recovers_them(
    redis_sync: redis.Redis, redis_async: aioredis.Redis, engine: AsyncEngine
) -> None:
    await asyncio.to_thread(ingest_fixture, redis_sync)

    with pytest.raises(ConnectionError):
        await track(redis_async, engine, consumer_name="tracker-0", sink=CrashAfter(2))

    # The failed batch was never acked: it is still in tracker-0's pending list...
    assert await pending(redis_async) > 0
    assert 0 < await row_count(engine) < EXPECTED_ROWS
    # ...so the restarted tracker (same name) re-reads it first, then carries on.
    await track(redis_async, engine, consumer_name="tracker-0")

    assert await row_count(engine) == EXPECTED_ROWS
    assert await pending(redis_async) == 0


async def test_undecodable_entry_is_dead_lettered_and_does_not_block_the_shard(
    redis_sync: redis.Redis, redis_async: aioredis.Redis, engine: AsyncEngine
) -> None:
    poison_id = await redis_async.xadd(raw_stream(0), {"d": b"{not json"})
    await asyncio.to_thread(ingest_fixture, redis_sync)

    stats = await track(redis_async, engine)

    assert stats.deadlettered == 1
    assert await row_count(engine) == EXPECTED_ROWS
    assert await pending(redis_async) == 0  # acked: it can never succeed, so don't retry
    parked_entries = await redis_async.xrange(DEADLETTER_STREAM)
    assert parked_entries is not None
    assert len(parked_entries) == 1
    _parked_id, parked = parked_entries[0]
    assert parked is not None
    assert parked[b"stream"] == raw_stream(0).encode()
    assert parked[b"id"] == poison_id
    assert parked[b"d"] == b"{not json"


async def test_geometry_and_timestamp_round_trip_exactly(
    redis_sync: redis.Redis, redis_async: aioredis.Redis, engine: AsyncEngine
) -> None:
    await asyncio.to_thread(ingest_fixture, redis_sync)
    await track(redis_async, engine)

    async with engine.connect() as conn:
        lat, lon, ts_ms = (
            await conn.execute(
                text(
                    "SELECT ST_Y(geom::geometry), ST_X(geom::geometry),"
                    " (extract(epoch FROM ts) * 1000)::bigint"
                    " FROM positions WHERE mmsi = 470689000 ORDER BY ts LIMIT 1"
                )
            )
        ).one()

    # First row of GULF PETROLEUM 4 in the fixture: 10/12/2026 06:00:00, 57.696467, 10.624413
    assert (lat, lon) == pytest.approx((57.696467, 10.624413), abs=1e-9)  # not swapped
    assert ts_ms == 1796882400000


async def test_deadlettered_entry_is_logged_with_its_shard(
    redis_async: aioredis.Redis,
    engine: AsyncEngine,
    capsys: pytest.CaptureFixture[str],
) -> None:
    configure_logging("INFO", "json")
    await redis_async.xadd(raw_stream(3), {"d": b"not json"})

    await track(redis_async, engine)

    records = [json.loads(x) for x in capsys.readouterr().out.splitlines() if x.startswith("{")]
    [entry] = [r for r in records if r["event"] == "entry_deadlettered"]
    assert entry["shard"] == 3
    assert entry["level"] == "warning"


def _counter(name: str) -> float:
    from darkwake.observability.metrics import REGISTRY

    return REGISTRY.get_sample_value(name) or 0.0


async def test_tracker_updates_prometheus_metrics(
    redis_sync: redis.Redis, redis_async: aioredis.Redis, engine: AsyncEngine
) -> None:
    """The registry moves by exactly what the stats say, and every stored fix is timed."""
    before = {
        n: _counter(n)
        for n in (
            "darkwake_entries_processed_total",
            "darkwake_position_rows_sent_total",
            "darkwake_ingest_to_commit_seconds_count",
            "darkwake_checkpoints_total",
        )
    }
    await asyncio.to_thread(ingest_fixture, redis_sync)

    stats = await track(redis_async, engine)

    def moved(name: str) -> float:
        return _counter(name) - before[name]

    assert moved("darkwake_entries_processed_total") == stats.entries
    assert moved("darkwake_position_rows_sent_total") == stats.rows_sent
    assert moved("darkwake_checkpoints_total") == stats.checkpoints
    # One latency observation per distinct stored fix: all of the fixture's rows came from a
    # message the tracker stamped, so none is missing and none is counted twice.
    assert moved("darkwake_ingest_to_commit_seconds_count") == EXPECTED_ROWS
