"""Slice 2.1: ``wm`` heartbeats on the real shard streams, and the tracker coping with them."""

import asyncio
from pathlib import Path

import orjson
import pytest
import redis
import redis.asyncio as aioredis
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncEngine

from darkwake.domain.models import PositionReport
from darkwake.ingest.replay_clock import ReplayClock
from darkwake.ingest.runner import run_ingest
from darkwake.ingest.watermarks import WatermarkEmitter
from darkwake.services.tracker import run_tracker
from darkwake.stream.codec import PAYLOAD_FIELD
from darkwake.stream.consumer import DEADLETTER_STREAM, GROUP, ShardConsumer
from darkwake.stream.producer import ShardedProducer
from darkwake.stream.sharding import raw_stream, shard_for

pytestmark = pytest.mark.integration

FIXTURE = Path(__file__).resolve().parents[1] / "fixtures" / "mini.csv"
K = 8
STREAMS = [raw_stream(k) for k in range(K)]
ACCEPTED = 3790
EXPECTED_ROWS = 2022
# Heartbeats are event-driven: one per event-second that contains an accepted fix. The fixture
# spans 1,199 s, of which 1,160 have traffic (measured; the unit test derives it independently).
SECOND_BUCKETS = 1160


def ingest_fixture_with_heartbeats(client: redis.Redis) -> tuple[ShardedProducer, int]:
    producer = ShardedProducer(client, shard_count=K)
    with FIXTURE.open(encoding="utf-8", newline="") as fh:
        stats = run_ingest(fh, producer, ReplayClock(None), watermarks=WatermarkEmitter(1000))
    return producer, stats.watermarks


def kinds(client: redis.Redis, shard: int) -> list[tuple[str, int]]:
    """[(type, event ts)] of one shard stream, in stream order."""
    entries = client.xrange(raw_stream(shard))
    assert isinstance(entries, list)
    out = []
    for _id, fields in entries:
        assert fields is not None
        data = orjson.loads(fields[PAYLOAD_FIELD.encode()])
        out.append((data["type"], data["ts"]))
    return out


def test_every_shard_gets_every_heartbeat_in_order(redis_sync: redis.Redis) -> None:
    producer, beats = ingest_fixture_with_heartbeats(redis_sync)

    assert producer.sent == ACCEPTED
    assert producer.watermarks_sent == beats * K
    assert beats == SECOND_BUCKETS
    per_shard = [[ts for kind, ts in kinds(redis_sync, k) if kind == "wm"] for k in range(K)]
    assert all(seq == per_shard[0] for seq in per_shard)  # same heartbeats everywhere
    assert per_shard[0] == sorted(set(per_shard[0]))  # strictly increasing


def test_no_fix_follows_a_heartbeat_with_an_older_time(redis_sync: redis.Redis) -> None:
    ingest_fixture_with_heartbeats(redis_sync)

    for k in range(K):
        last_beat = 0
        for kind, ts in kinds(redis_sync, k):
            if kind == "wm":
                last_beat = ts
            else:
                assert ts >= last_beat  # wm(t) really is a promise about the input so far


def test_a_shard_with_no_traffic_still_receives_heartbeats(redis_sync: redis.Redis) -> None:
    """The idle-shard problem, on real streams: only one vessel, so 7 shards see no fixes."""
    vessel = 219_000_001
    producer = ShardedProducer(redis_sync, shard_count=K)
    emitter = WatermarkEmitter(1000)
    for second in range(10):
        ts = 1_796_882_400_000 + second * 1000
        if (beat := emitter.observe(ts)) is not None:
            producer.add_watermark(beat)
        producer.add(PositionReport(mmsi=vessel, ts_ms=ts, lat=57.0, lon=10.0, source="test"))
    producer.flush()

    own = shard_for(vessel, K)
    for k in range(K):
        entries = kinds(redis_sync, k)
        beats = [ts for kind, ts in entries if kind == "wm"]
        assert len(beats) == 10  # idle or not, every shard sees event time move
        assert len(entries) == 10 + (10 if k == own else 0)


async def test_tracker_acks_heartbeats_without_dead_lettering_or_changing_rows(
    redis_sync: redis.Redis, redis_async: aioredis.Redis, engine: AsyncEngine
) -> None:
    _, beats = await asyncio.to_thread(ingest_fixture_with_heartbeats, redis_sync)
    consumer = ShardConsumer(redis_async, STREAMS, "tracker-test", count=100, block_ms=100)

    stats = await run_tracker(consumer, engine, stop_when_idle=True)

    assert stats.watermarks == beats * K
    assert stats.entries == ACCEPTED + beats * K
    assert stats.deadlettered == 0
    assert await redis_async.xlen(DEADLETTER_STREAM) == 0
    async with engine.connect() as conn:
        assert await conn.scalar(text("SELECT count(*) FROM positions")) == EXPECTED_ROWS
    for stream in STREAMS:
        assert (await redis_async.xpending(stream, GROUP))["pending"] == 0
