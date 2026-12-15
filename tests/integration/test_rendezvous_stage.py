"""Slice 3.3 "done when": the synthetic pair on the real pipeline gives one OPEN and one CLOSE.

Real Redis and real PostGIS, the whole path of DESIGN §3.2/§6.3:

    ingest -> ais.raw:{k} -> trackers (slow sampler, W_k) -> positions.slow
           -> rendezvous stage (min watermark, pair state machine) -> anomaly_events + positions

``tests/rendezvous_scenario.py`` says what the input contains and what must (and must not)
come out. The crash tests are the §5.2 table for the stage: whatever point it dies at, the
restart ends in the rows and notices of an uninterrupted run.
"""

import asyncio
from collections.abc import Sequence
from dataclasses import dataclass, replace

import pytest
import redis
import redis.asyncio as aioredis
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncConnection, AsyncEngine

from darkwake.db.positions import insert_positions
from darkwake.detectors.rendezvous import RendezvousConfig, RendezvousDetector
from darkwake.domain.models import PositionReport, StoredFix
from darkwake.services.rendezvous import RendezvousService, RendezvousStats
from darkwake.services.tracker import PositionSink, TrackerStats, run_tracker
from darkwake.stream.checkpoint import (
    Checkpoint,
    FencedError,
    StageCheckpointStore,
    decode_checkpoint,
)
from darkwake.stream.codec import (
    PAYLOAD_FIELD,
    ShardWatermark,
    decode_event,
    decode_slow_message,
)
from darkwake.stream.consumer import ShardConsumer
from darkwake.stream.events import EVENTS_STREAM, EventPublisher
from darkwake.stream.producer import ShardedProducer
from darkwake.stream.sharding import raw_stream, shard_for
from darkwake.stream.slow import SLOW_GROUP, SLOW_STREAM, SlowPublisher
from darkwake.tracking.processor import ProcessorConfig
from rendezvous_scenario import (
    PAIR_CLOSE_TICK,
    PAIR_END,
    PAIR_OPEN_TICK,
    PAIR_START,
    RENDEZVOUS_VESSELS,
    TUG,
    A,
    B,
    rendezvous_scenario,
)
from scenario import Message

pytestmark = pytest.mark.integration

K = 8
STREAMS = [raw_stream(k) for k in range(K)]
READ_COUNT = 40  # small, so the input spans many batches
CFG = ProcessorConfig()
PAIR_KEY = f"RENDEZVOUS:{A}:{B}:{PAIR_START}"


def produce(client: redis.Redis, messages: list[Message]) -> int:
    producer = ShardedProducer(client, shard_count=K)
    for m in messages:
        if isinstance(m, int):
            producer.add_watermark(m)
        else:
            producer.add(m)
    producer.flush()
    return producer.sent + producer.watermarks_sent


async def track(client: aioredis.Redis, engine: AsyncEngine) -> TrackerStats:
    consumer = ShardConsumer(client, STREAMS, "tracker-0", count=READ_COUNT, block_ms=50)
    return await run_tracker(
        consumer,
        engine,
        CFG,
        publisher=EventPublisher(client),
        slow_publisher=SlowPublisher(client),
        stop_when_idle=True,
    )


def stage_consumer(client: aioredis.Redis, name: str = "rdv-0") -> ShardConsumer:
    return ShardConsumer(
        client, [SLOW_STREAM], name, group=SLOW_GROUP, count=READ_COUNT, block_ms=50
    )


def stage(
    client: aioredis.Redis,
    engine: AsyncEngine,
    store: StageCheckpointStore | None = None,
    sink: PositionSink = insert_positions,
    consumer: ShardConsumer | None = None,
) -> RendezvousService:
    return RendezvousService(
        consumer or stage_consumer(client),
        engine,
        store or StageCheckpointStore(client, SLOW_GROUP, SLOW_STREAM),
        RendezvousDetector(RendezvousConfig(), K),
        EventPublisher(client),
        sink,
    )


async def rows(engine: AsyncEngine, sql: str) -> list[tuple[object, ...]]:
    async with engine.connect() as conn:
        return [tuple(r) for r in (await conn.execute(text(sql))).all()]


async def rendezvous_events(engine: AsyncEngine) -> list[tuple[object, ...]]:
    return await rows(
        engine,
        "SELECT event_key, status::text, mmsi, other_mmsi,"
        " (extract(epoch FROM start_ts) * 1000)::bigint,"
        " (extract(epoch FROM end_ts) * 1000)::bigint, score, details::text"
        " FROM anomaly_events WHERE type = 'RENDEZVOUS' ORDER BY event_key",
    )


async def db_state(
    engine: AsyncEngine,
) -> tuple[list[tuple[object, ...]], list[tuple[object, ...]]]:
    events = await rows(
        engine,
        "SELECT event_key, id::text, type::text, status::text, mmsi, other_mmsi, start_ts,"
        " end_ts, ST_AsText(geom::geometry), score, details::text, detector_version"
        " FROM anomaly_events ORDER BY event_key",
    )
    positions = await rows(
        engine,
        "SELECT mmsi, ts, ST_AsText(geom::geometry), sog_kn, kind::text"
        " FROM positions ORDER BY mmsi, ts",
    )
    return events, positions


async def notices(client: aioredis.Redis) -> list[bytes]:
    out: list[bytes] = []
    for _, fields in await client.xrange(EVENTS_STREAM) or []:
        assert fields is not None
        payload = fields[PAYLOAD_FIELD.encode()]
        assert isinstance(payload, bytes)
        out.append(payload)
    return out


async def slow_entries(client: aioredis.Redis) -> list[PositionReport | ShardWatermark]:
    out: list[PositionReport | ShardWatermark] = []
    for _, fields in await client.xrange(SLOW_STREAM) or []:
        assert fields is not None
        payload = fields[PAYLOAD_FIELD.encode()]
        assert isinstance(payload, bytes)
        out.append(decode_slow_message(payload))
    return out


async def stage_pending(client: aioredis.Redis) -> int:
    return int((await client.xpending(SLOW_STREAM, SLOW_GROUP))["pending"])


@dataclass
class Clean:
    """The reference: one uninterrupted run of tracker and stage over the scenario."""

    state: tuple[list[tuple[object, ...]], list[tuple[object, ...]]]
    notices: list[bytes]
    tracker: TrackerStats
    stage: RendezvousStats
    stage_batches: int


async def reset(client: redis.Redis, engine: AsyncEngine) -> None:
    await asyncio.to_thread(client.flushdb)
    async with engine.begin() as conn:
        await conn.execute(text("TRUNCATE positions, anomaly_events"))


async def clean_run(
    redis_sync: redis.Redis, redis_async: aioredis.Redis, engine: AsyncEngine
) -> Clean:
    await asyncio.to_thread(produce, redis_sync, rendezvous_scenario())
    tstats = await track(redis_async, engine)
    service = stage(redis_async, engine)
    sstats = await service.run(stop_when_idle=True)
    return Clean(await db_state(engine), await notices(redis_async), tstats, sstats, sstats.batches)


# ---------------------------------------------------------------------- the claim


async def test_the_synthetic_pair_gives_exactly_one_open_and_one_close(
    redis_sync: redis.Redis, redis_async: aioredis.Redis, engine: AsyncEngine
) -> None:
    clean = await clean_run(redis_sync, redis_async, engine)

    # One event row, closed: the CLOSE updated the OPEN row (same key), it did not add a second.
    ((key, status, mmsi, other, start, end, score, details),) = await rendezvous_events(engine)
    assert (key, status, mmsi, other) == (PAIR_KEY, "CLOSED", A, B)
    assert start == PAIR_START
    assert end == PAIR_END  # the last time both were seen within 1.5 D
    assert 0.25 <= float(str(score)) <= 1.0
    assert '"close_reason": "DISTANCE"' in str(details)
    assert clean.stage.by_type == {"RENDEZVOUS/OPEN": 1, "RENDEZVOUS/CLOSED": 1}
    assert (clean.stage.opened, clean.stage.closed) == (1, 1)

    # The live feed saw both halves, with the same id and the two vessels.
    pair_notices = [decode_event(n) for n in clean.notices if b'"etype":"RENDEZVOUS"' in n]
    assert [(n.op, n.mmsi, n.other_mmsi, n.key) for n in pair_notices] == [
        ("open", A, B, PAIR_KEY),
        ("close", A, B, PAIR_KEY),
    ]
    assert pair_notices[0].id == pair_notices[1].id
    assert pair_notices[1].end_ts_ms == PAIR_END


async def test_decoys_and_other_anomalies_do_not_cross_talk(
    redis_sync: redis.Redis, redis_async: aioredis.Redis, engine: AsyncEngine
) -> None:
    clean = await clean_run(redis_sync, redis_async, engine)

    # Near-miss (40 min), wide pair (700 m) and the tug pair: no event of any kind.
    involved = {m for row in await rendezvous_events(engine) for m in row[2:4]}
    assert involved == {A, B}
    # The slice-2.5 vessels are still found by the trackers, and are not slow.
    assert clean.tracker.events_by_type == {
        "DARK_GAP/OPEN": 3,
        "DARK_GAP/CLOSED": 2,
        "TELEPORT/CLOSED": 2,
    }
    assert await stage_pending(redis_async) == 0


async def test_the_events_anchor_fixes_are_in_positions(
    redis_sync: redis.Redis, redis_async: aioredis.Redis, engine: AsyncEngine
) -> None:
    await clean_run(redis_sync, redis_async, engine)

    # D5 rule 3: each vessel's sample at OPEN and at CLOSE is stored with the event.
    stored = {
        (int(str(m)), int(str(ts))): str(kind)
        for m, ts, kind in await rows(
            engine,
            f"SELECT mmsi, (extract(epoch FROM ts) * 1000)::bigint, kind::text FROM positions"
            f" WHERE mmsi IN ({A}, {B})",
        )
    }
    for mmsi in (A, B):
        for ts in (PAIR_OPEN_TICK, PAIR_END):  # both report every minute: sample == tick
            # The tracker's 10 s sampling may have stored it first (first reason wins).
            assert stored.get((mmsi, ts)) in {"SAMPLED", "ANCHOR"}


# ---------------------------------------------------------------------- the repartition


async def test_positions_slow_carries_only_slow_samples_and_each_watermark_follows_its_samples(
    redis_sync: redis.Redis, redis_async: aioredis.Redis, engine: AsyncEngine
) -> None:
    clean = await clean_run(redis_sync, redis_async, engine)
    entries = await slow_entries(redis_async)

    samples = [e for e in entries if isinstance(e, PositionReport)]
    marks = [(i, e) for i, e in enumerate(entries) if isinstance(e, ShardWatermark)]
    assert len(samples) == clean.tracker.slow_samples
    assert len(marks) == clean.tracker.slow_watermarks > 0

    # Only slow, non-tug vessels; at most one sample per vessel per minute (D4/§6.3).
    assert {s.mmsi for s in samples} <= set(RENDEZVOUS_VESSELS) - {TUG}
    last_ts: dict[int, int] = {}
    for s in samples:
        assert s.sog_kn is not None
        assert s.sog_kn <= 3.0
        assert s.mmsi not in last_ts or s.ts_ms - last_ts[s.mmsi] >= 60_000
        last_ts[s.mmsi] = s.ts_ms

    # The contract the stage's clock rests on: when W_k is announced, every sample of shard k
    # at or before it has already been sent. And each shard's W_k only grows.
    for i, mark in marks:
        later = [
            e
            for e in entries[i + 1 :]
            if isinstance(e, PositionReport)
            and shard_for(e.mmsi, K) == mark.shard
            and e.ts_ms <= mark.ts_ms
        ]
        assert later == []
    for shard in range(K):
        series = [m.ts_ms for _, m in marks if m.shard == shard]
        assert series == sorted(series)
        assert series  # every shard reported: the idle-shard problem is solved by heartbeats


# ---------------------------------------------------------------------- recovery (§5.2)


@dataclass
class Chaos:
    """Where the stage dies. Every field is optional; the first to trigger kills it.

    ``checkpoints``     die before the Nth checkpoint+ack script (0 = the very first)
    ``sink``            die before the database commit of the Nth batch that has something to write
    ``after_sink``      die at the first checkpoint+ack after N such commits: the database holds
                        the event, the entries are still pending (the §5.2 row "after DB commit,
                        before Lua ack+ckpt")
    """

    checkpoints: int | None = None
    sink: int | None = None
    after_sink: int | None = None
    commits_ok: int = 0
    scripts_ok: int = 0

    async def write(self, conn: AsyncConnection, fixes: Sequence[StoredFix]) -> int:
        if self.sink is not None and self.commits_ok >= self.sink:
            raise ConnectionError("killed before commit")
        sent = await insert_positions(conn, fixes)
        self.commits_ok += 1
        return sent


class CrashingCheckpoints(StageCheckpointStore):
    def __init__(self, client: aioredis.Redis, chaos: Chaos) -> None:
        super().__init__(client, SLOW_GROUP, SLOW_STREAM)
        self.chaos = chaos

    async def commit(self, epoch: int, checkpoint: Checkpoint, entry_ids: Sequence[str]) -> int:
        c = self.chaos
        if (c.checkpoints is not None and c.scripts_ok >= c.checkpoints) or (
            c.after_sink is not None and c.commits_ok >= c.after_sink
        ):
            raise ConnectionError("killed after commit, before ack+checkpoint")
        c.scripts_ok += 1
        return await super().commit(epoch, checkpoint, entry_ids)


# The scenario's stage runs ~32 batches: OPEN is decided in about the 13th, CLOSE in the 21st.
CRASHES = {
    "first-batch": Chaos(checkpoints=0),
    "before-open": Chaos(checkpoints=5),
    "between-open-and-close": Chaos(checkpoints=17),
    "after-close": Chaos(checkpoints=28),
    "before-open-commit": Chaos(sink=0),
    "after-open-commit-before-ack": Chaos(after_sink=1),
    "before-close-commit": Chaos(sink=1),
    "after-close-commit-before-ack": Chaos(after_sink=2),
}


@pytest.mark.parametrize("template", CRASHES.values(), ids=CRASHES.keys())
async def test_kill_and_restart_of_the_stage_gives_identical_events(
    template: Chaos,
    redis_sync: redis.Redis,
    redis_async: aioredis.Redis,
    engine: AsyncEngine,
) -> None:
    chaos = replace(template)  # a fresh counter per run
    clean = await clean_run(redis_sync, redis_async, engine)
    assert clean.stage_batches > 28  # every checkpoint crash point exists
    # Again from scratch (the tracker's output is deterministic), but the stage dies part-way.
    await reset(redis_sync, engine)
    await asyncio.to_thread(produce, redis_sync, rendezvous_scenario())
    await track(redis_async, engine)

    with pytest.raises(ConnectionError):
        await stage(redis_async, engine, CrashingCheckpoints(redis_async, chaos), chaos.write).run(
            stop_when_idle=True
        )

    stats = await stage(redis_async, engine, consumer=stage_consumer(redis_async, "rdv-1")).run(
        stop_when_idle=True
    )

    assert stats.restored is (chaos.checkpoints != 0)  # first batch: nothing to restore
    assert await stage_pending(redis_async) == 0
    assert await db_state(engine) == clean.state  # events and every stored fix, identical
    # Notices are at-least-once (a crash between publish and ack repeats them), but the set
    # is the clean run's and every repeat is byte-identical: the id is the dedupe key.
    assert set(await notices(redis_async)) == set(clean.notices)


async def test_reading_the_whole_slow_stream_again_changes_nothing(
    redis_sync: redis.Redis, redis_async: aioredis.Redis, engine: AsyncEngine
) -> None:
    clean = await clean_run(redis_sync, redis_async, engine)
    await redis_async.xgroup_setid(SLOW_STREAM, SLOW_GROUP, id="0")  # rewind the group

    stats = await stage(redis_async, engine).run(stop_when_idle=True)

    assert stats.skipped == stats.entries > 0  # all at or before the checkpoint: acked only
    assert await db_state(engine) == clean.state


async def test_a_stage_with_no_checkpoint_replaying_the_stream_converges_to_the_same_rows(
    redis_sync: redis.Redis, redis_async: aioredis.Redis, engine: AsyncEngine
) -> None:
    clean = await clean_run(redis_sync, redis_async, engine)
    await redis_async.delete("ckpt:rdv")  # lose the state, keep the rows and the stream
    await redis_async.xgroup_setid(SLOW_STREAM, SLOW_GROUP, id="0")

    stats = await stage(redis_async, engine).run(stop_when_idle=True)

    assert not stats.restored
    assert stats.events_noop == 2  # OPEN hit ON CONFLICT, CLOSE found the row already closed
    assert await db_state(engine) == clean.state


async def test_a_second_stage_fences_the_first(
    redis_sync: redis.Redis, redis_async: aioredis.Redis, engine: AsyncEngine
) -> None:
    await asyncio.to_thread(produce, redis_sync, rendezvous_scenario(noise=False))
    await track(redis_async, engine)
    c1 = stage_consumer(redis_async, "rdv-1")
    first = stage(redis_async, engine, consumer=c1)
    await first.start()
    await stage(redis_async, engine, consumer=stage_consumer(redis_async, "rdv-2")).start()

    with pytest.raises(FencedError):  # the zombie cannot write a checkpoint or ack
        await first.process_batch(await c1.read())
    checkpoint = await StageCheckpointStore(redis_async, SLOW_GROUP, SLOW_STREAM).load()
    assert checkpoint is None  # nothing it did reached the newer owner's state


async def test_the_checkpoint_is_readable_json(
    redis_sync: redis.Redis, redis_async: aioredis.Redis, engine: AsyncEngine
) -> None:
    await clean_run(redis_sync, redis_async, engine)
    raw = await redis_async.get("ckpt:rdv")
    assert raw is not None
    checkpoint = decode_checkpoint(raw)
    assert checkpoint.last_id is not None
    assert {"v", "clock", "last_tick", "samples", "pairs"} <= set(checkpoint.state)
    assert [p["phase"] for p in checkpoint.state["pairs"]] == []  # the pair has closed
    assert sorted(w[0] for w in checkpoint.state["clock"]) == list(range(K))  # every shard
    assert PAIR_CLOSE_TICK > PAIR_OPEN_TICK  # (the scenario's own sanity)
