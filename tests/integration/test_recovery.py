"""Slice 2.5 "done when": kill/restart a single worker -> identical events (DESIGN §5.2).

Every test compares against a *clean* run of the same input: the anomaly rows, the stored
positions and the set of published notices must be byte-for-byte the same, whatever point
the worker died at. Each crash point is one row of the §5.2 crash-window table:

    before the DB commit                  sink raises
    after the commit, before ack+ckpt     checkpoint commit raises before its Lua script
    between two shards' ack+ckpt          the same, part-way through a batch's shards
    after ack+ckpt                        (every crash also leaves earlier batches here)

A "kill" is an exception out of the tracker: its in-memory state is gone, exactly as with
``docker kill``. The restart is a new Tracker with the same consumer name.
"""

import asyncio
from collections.abc import Sequence

import pytest
import redis
import redis.asyncio as aioredis
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncConnection, AsyncEngine

from darkwake.db.positions import insert_positions
from darkwake.domain.models import StoredFix
from darkwake.services.tracker import PositionSink, Tracker, TrackerStats
from darkwake.stream.checkpoint import (
    Checkpoint,
    CheckpointStore,
    checkpoint_key,
    decode_checkpoint,
    epoch_key,
)
from darkwake.stream.codec import PAYLOAD_FIELD
from darkwake.stream.consumer import GROUP, ShardConsumer
from darkwake.stream.events import EVENTS_STREAM, EventPublisher
from darkwake.stream.producer import ShardedProducer
from darkwake.stream.sharding import raw_stream
from darkwake.tracking.processor import ProcessorConfig, ShardProcessor
from scenario import Message, scenario

pytestmark = pytest.mark.integration

K = 8
STREAMS = [raw_stream(k) for k in range(K)]
# 60 s buckets over the scenario's 20 s step: two fixes in three are not stored, so a restart
# that forgot the sampler's state would store different rows (D5, slice 2.6).
CFG = ProcessorConfig(sample_bucket_ms=60_000)
READ_COUNT = 40  # per stream per read: small, so the input spans many batches


def produce(client: redis.Redis, messages: list[Message]) -> int:
    producer = ShardedProducer(client, shard_count=K)
    for m in messages:
        if isinstance(m, int):
            producer.add_watermark(m)
        else:
            producer.add(m)
    producer.flush()
    return producer.sent + producer.watermarks_sent


def tracker(
    client: aioredis.Redis,
    engine: AsyncEngine,
    sink: PositionSink = insert_positions,
    store: CheckpointStore | None = None,
) -> Tracker:
    consumer = ShardConsumer(client, STREAMS, "tracker-0", count=READ_COUNT, block_ms=50)
    return Tracker(
        consumer,
        engine,
        store or CheckpointStore(client, GROUP),
        lambda: ShardProcessor(CFG),
        EventPublisher(client),
        sink,
    )


async def track(
    client: aioredis.Redis,
    engine: AsyncEngine,
    sink: PositionSink = insert_positions,
    store: CheckpointStore | None = None,
) -> TrackerStats:
    return await tracker(client, engine, sink, store).run(stop_when_idle=True)


class CrashingSink:
    """Commits ``ok`` batches of positions, then dies before the next commit."""

    def __init__(self, ok: int) -> None:
        self.ok = ok

    async def __call__(self, conn: AsyncConnection, reports: Sequence[StoredFix]) -> int:
        if self.ok == 0:
            raise ConnectionError("killed before commit")
        self.ok -= 1
        return await insert_positions(conn, reports)


class CrashingCheckpoints(CheckpointStore):
    """Runs ``ok`` checkpoint+ack scripts, then dies just before the next one.

    The batch's Postgres transaction has already committed at that point. With ``ok`` not a
    multiple of K the crash lands between two shards of the same batch.
    """

    def __init__(self, client: aioredis.Redis, ok: int) -> None:
        super().__init__(client, GROUP)
        self.ok = ok

    async def commit(
        self, shard: int, epoch: int, checkpoint: Checkpoint, entry_ids: Sequence[str]
    ) -> int:
        if self.ok == 0:
            raise ConnectionError("killed after commit, before ack+checkpoint")
        self.ok -= 1
        return await super().commit(shard, epoch, checkpoint, entry_ids)


async def db_state(
    engine: AsyncEngine,
) -> tuple[list[tuple[object, ...]], list[tuple[object, ...]]]:
    async with engine.connect() as conn:
        events = (
            await conn.execute(
                text(
                    "SELECT event_key, id::text, type::text, status::text, mmsi, start_ts,"
                    " end_ts, ST_AsText(geom::geometry), score, details::text,"
                    " detector_version FROM anomaly_events ORDER BY event_key"
                )
            )
        ).all()
        positions = (
            await conn.execute(
                text(
                    "SELECT mmsi, ts, ST_AsText(geom::geometry), sog_kn, cog_deg,"
                    " heading_deg, nav_status, kind::text FROM positions ORDER BY mmsi, ts"
                )
            )
        ).all()
    return [tuple(r) for r in events], [tuple(r) for r in positions]


async def notices(client: aioredis.Redis) -> set[bytes]:
    out: set[bytes] = set()
    for _, fields in await client.xrange(EVENTS_STREAM) or []:
        assert fields is not None
        payload = fields[PAYLOAD_FIELD.encode()]
        assert isinstance(payload, bytes)
        out.add(payload)
    return out


async def pending(client: aioredis.Redis) -> int:
    total = 0
    for stream in STREAMS:
        total += int((await client.xpending(stream, GROUP))["pending"])
    return total


async def reset(client: redis.Redis, engine: AsyncEngine) -> None:
    await asyncio.to_thread(client.flushdb)
    async with engine.begin() as conn:
        await conn.execute(text("TRUNCATE positions, anomaly_events"))


async def clean_run(
    redis_sync: redis.Redis, redis_async: aioredis.Redis, engine: AsyncEngine
) -> tuple[object, set[bytes], int]:
    """The reference: one uninterrupted run. Leaves Redis and Postgres empty again."""
    total = await asyncio.to_thread(produce, redis_sync, scenario())
    stats = await track(redis_async, engine)
    assert stats.entries == total
    assert stats.events_by_type == {
        "DARK_GAP/OPEN": 3,
        "DARK_GAP/CLOSED": 2,
        "TELEPORT/CLOSED": 2,
    }
    state, sent = await db_state(engine), await notices(redis_async)
    await reset(redis_sync, engine)
    return state, sent, total


CRASHES = {
    "before-db-commit": {"sink": 5},
    "after-commit-before-ack": {"checkpoints": 3 * K},  # batch 4, before its first shard
    "between-shards-of-a-batch": {"checkpoints": 6 * K + 3},  # batch 7: 3 shards done, 5 not
    "first-batch": {"checkpoints": 0},
}


@pytest.mark.parametrize("crash", CRASHES.values(), ids=CRASHES.keys())
async def test_kill_and_restart_gives_identical_events(
    crash: dict[str, int],
    redis_sync: redis.Redis,
    redis_async: aioredis.Redis,
    engine: AsyncEngine,
) -> None:
    expected_state, expected_notices, total = await clean_run(redis_sync, redis_async, engine)
    await asyncio.to_thread(produce, redis_sync, scenario())

    sink: PositionSink = CrashingSink(crash["sink"]) if "sink" in crash else insert_positions
    store = (
        CrashingCheckpoints(redis_async, crash["checkpoints"]) if "checkpoints" in crash else None
    )
    with pytest.raises(ConnectionError):
        await track(redis_async, engine, sink=sink, store=store)
    assert await pending(redis_async) > 0  # the dying batch was never acked

    restarted = await track(redis_async, engine)

    assert await db_state(engine) == expected_state
    assert await notices(redis_async) == expected_notices  # republished, never different
    assert await pending(redis_async) == 0
    if crash != CRASHES["first-batch"]:
        # Resumed from checkpoints: only the unacknowledged tail was read again.
        assert restarted.restored == K
        assert restarted.entries < total


async def test_repeated_kills_converge_to_the_clean_run(
    redis_sync: redis.Redis, redis_async: aioredis.Redis, engine: AsyncEngine
) -> None:
    expected_state, expected_notices, _ = await clean_run(redis_sync, redis_async, engine)
    await asyncio.to_thread(produce, redis_sync, scenario())

    for crash in (CrashingCheckpoints(redis_async, 2 * K + 1), CrashingCheckpoints(redis_async, 5)):
        with pytest.raises(ConnectionError):
            await track(redis_async, engine, store=crash)
    with pytest.raises(ConnectionError):
        await track(redis_async, engine, sink=CrashingSink(3))
    await track(redis_async, engine)

    assert await db_state(engine) == expected_state
    assert await notices(redis_async) == expected_notices


async def test_zombie_worker_is_fenced_and_cannot_overwrite_the_checkpoint(
    redis_sync: redis.Redis, redis_async: aioredis.Redis, engine: AsyncEngine
) -> None:
    expected_state, _, _ = await clean_run(redis_sync, redis_async, engine)
    await asyncio.to_thread(produce, redis_sync, scenario())
    zombie = tracker(redis_async, engine)
    await zombie.start()  # epoch 1 on every shard
    successor = tracker(redis_async, engine)
    await successor.start()  # epoch 2: the zombie's token is stale

    consumer = ShardConsumer(redis_async, STREAMS, "tracker-0", count=READ_COUNT, block_ms=50)
    for stream in STREAMS:
        await consumer.assign(stream)
    await zombie.process_batch(await consumer.read())  # DB rows land, the checkpoint script refuses

    assert zombie.stats.lost == K  # every shard fenced and dropped; no exception, no overwrite
    assert zombie.owned_shards == []
    for k in range(K):
        assert await redis_async.get(checkpoint_key(k)) is None  # nothing written
        assert await redis_async.get(epoch_key(k)) == b"2"
    assert await pending(redis_async) > 0  # nothing acked either
    await successor.run(stop_when_idle=True)
    assert await db_state(engine) == expected_state  # the zombie's DB rows were identical


async def test_checkpoint_is_readable_and_covers_every_entry(
    redis_sync: redis.Redis, redis_async: aioredis.Redis, engine: AsyncEngine
) -> None:
    await asyncio.to_thread(produce, redis_sync, scenario())
    stats = await track(redis_async, engine)

    assert stats.checkpoints > K
    for k, stream in enumerate(STREAMS):
        payload = await redis_async.get(checkpoint_key(k))
        assert payload is not None
        checkpoint = decode_checkpoint(payload)  # plain JSON: `redis-cli GET` shows it too
        newest = await redis_async.xrevrange(stream, count=1)
        assert newest is not None
        [(last_id, _)] = newest
        assert isinstance(last_id, bytes)
        assert checkpoint.last_id == last_id.decode()
        assert checkpoint.epoch == 1
        assert checkpoint.state["pipeline"]["reorder"]["held"] == []  # drained at the end


async def test_rewound_group_skips_what_the_checkpoint_already_contains(
    redis_sync: redis.Redis, redis_async: aioredis.Redis, engine: AsyncEngine
) -> None:
    total = await asyncio.to_thread(produce, redis_sync, scenario())
    await track(redis_async, engine)
    before = await db_state(engine)
    for stream in STREAMS:
        await redis_async.xgroup_setid(stream, GROUP, id="0")

    again = await track(redis_async, engine)

    assert again.skipped == again.entries == total  # acked, not applied a second time
    assert again.events == 0
    assert await db_state(engine) == before


async def test_every_events_anchor_fixes_are_stored_though_most_fixes_are_not(
    redis_sync: redis.Redis, redis_async: aioredis.Redis, engine: AsyncEngine
) -> None:
    """Slice 2.6 "done when": e2e, every event's anchors exist in ``positions`` (D5 rule 3)."""
    total = await asyncio.to_thread(produce, redis_sync, scenario())
    await track(redis_async, engine)

    async with engine.connect() as conn:
        stored = int(await conn.scalar(text("SELECT count(*) FROM positions")) or 0)
        accepted_upper_bound = total  # every entry is at most one fix
        missing = (
            await conn.execute(
                text(
                    """
                    SELECT e.event_key, a.label, a.ts
                      FROM anomaly_events e
                      CROSS JOIN LATERAL (VALUES
                          ('start', e.start_ts),
                          ('end', e.end_ts),
                          ('p1', CASE WHEN e.type = 'TELEPORT'
                                 THEN to_timestamp((e.details->>'from_ts_ms')::bigint / 1000.0)
                                 END)
                      ) AS a(label, ts)
                     WHERE a.ts IS NOT NULL
                       AND NOT EXISTS (SELECT 1 FROM positions p
                                        WHERE p.mmsi = e.mmsi AND p.ts = a.ts)
                    """
                )
            )
        ).all()
        result = await conn.execute(text("SELECT kind::text, count(*) FROM positions GROUP BY 1"))
        kinds: dict[str, int] = {str(k): int(n) for k, n in result.all()}
    assert missing == []
    assert 0 < stored < accepted_upper_bound / 2  # sampled for real: most fixes are not stored
    assert kinds.get("ANCHOR", 0) > 0
    assert kinds.get("GLITCH") == 1  # the scenario's one rejected outlier, kept as evidence
