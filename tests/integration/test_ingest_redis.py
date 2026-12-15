"""Slice 1.2: the fixture replayed into real Redis shard streams.

Uses Redis database 15 and flushes it per test, so dev data in db 0 is never touched.
"""

import time
from collections import defaultdict
from collections.abc import Iterator
from pathlib import Path

import pytest
import redis

from darkwake.config import Settings
from darkwake.ingest.replay_clock import ReplayClock
from darkwake.ingest.runner import run_ingest
from darkwake.stream.codec import PAYLOAD_FIELD, decode_position
from darkwake.stream.producer import ShardedProducer
from darkwake.stream.sharding import raw_stream, shard_for

pytestmark = pytest.mark.integration

FIXTURE = Path(__file__).resolve().parents[1] / "fixtures" / "mini.csv"
TEST_DB = 15
K = 8


@pytest.fixture
def client() -> Iterator[redis.Redis]:
    url = Settings().redis_url
    client = redis.Redis(host=url.host or "127.0.0.1", port=url.port or 6379, db=TEST_DB)
    client.flushdb()
    yield client
    client.flushdb()
    client.close()


def ingest_fixture(client: redis.Redis, speed: float | None) -> ShardedProducer:
    producer = ShardedProducer(client, shard_count=K, batch_size=200)
    with FIXTURE.open(encoding="utf-8", newline="") as fh:
        run_ingest(fh, producer, ReplayClock(speed))
    return producer


def read_all(client: redis.Redis) -> dict[int, list[tuple[int, int]]]:
    """shard -> [(mmsi, ts_ms), ...] in stream order."""
    out: dict[int, list[tuple[int, int]]] = {}
    for shard in range(K):
        entries = client.xrange(raw_stream(shard))
        assert isinstance(entries, list)  # sync client; the stub type also covers async
        out[shard] = []
        for _entry_id, fields in entries:
            assert fields is not None
            payload = fields[PAYLOAD_FIELD.encode()]
            assert isinstance(payload, bytes)
            report, _ingest_ms = decode_position(payload)
            out[shard].append((report.mmsi, report.ts_ms))
    return out


def test_every_accepted_row_lands_in_exactly_its_shard(client: redis.Redis) -> None:
    producer = ingest_fixture(client, speed=None)
    by_shard = read_all(client)

    assert sum(len(v) for v in by_shard.values()) == producer.sent == 3790
    shards_of: dict[int, set[int]] = defaultdict(set)
    for shard, entries in by_shard.items():
        for mmsi, _ in entries:
            shards_of[mmsi].add(shard)
    # Single writer per vessel: every vessel appears in one shard, the one crc32 picks.
    assert {m: s for m, s in shards_of.items()} == {m: {shard_for(m, K)} for m in shards_of}


def test_stream_order_is_event_time_order_per_vessel(client: redis.Redis) -> None:
    ingest_fixture(client, speed=None)

    for entries in read_all(client).values():
        last_ts: dict[int, int] = {}
        for mmsi, ts in entries:
            assert ts >= last_ts.get(mmsi, 0)
            last_ts[mmsi] = ts


def test_pipelining_uses_one_round_trip_per_batch(client: redis.Redis) -> None:
    producer = ingest_fixture(client, speed=None)

    assert producer.flushes == -(-3790 // 200)  # ceil: 19 round trips, not 3,790


def test_replay_speed_is_honoured_in_wall_time(client: redis.Redis) -> None:
    # The fixture spans 1,199 s of event time; at 2,400x that is ~0.5 s of wall time.
    started = time.perf_counter()
    ingest_fixture(client, speed=2400)
    elapsed = time.perf_counter() - started

    assert 0.45 <= elapsed <= 2.0
