"""Slice 3.1: leases, epoch fencing, XAUTOCLAIM takeover, dead-letter, N trackers.

Done when (DESIGN §11): chaos test, kill 1 of 2 -> the survivor takes the shards and the
event diff against an uninterrupted run is empty.

A "kill" is an exception out of ``Tracker.run``: nothing is released, no checkpoint is
flushed, the in-memory state is gone, exactly as with ``docker kill``. Leases are short
(600 ms, renewed every 150 ms) so failover takes a second instead of 15.
"""

import asyncio
import contextlib
import time
from collections.abc import AsyncIterator, Callable, Coroutine
from typing import Any

import pytest
import redis
import redis.asyncio as aioredis
from sqlalchemy.ext.asyncio import AsyncEngine
from test_recovery import (
    CFG,
    READ_COUNT,
    STREAMS,
    CrashingSink,
    K,
    clean_run,
    db_state,
    notices,
    pending,
    produce,
)

from darkwake.db.positions import insert_positions
from darkwake.services.tracker import PositionSink, Tracker
from darkwake.stream.checkpoint import CheckpointStore, checkpoint_key, epoch_key
from darkwake.stream.consumer import DEADLETTER_STREAM, GROUP, ShardConsumer
from darkwake.stream.events import EventPublisher
from darkwake.stream.lease import LeaseStore, heartbeat_key, lease_key
from darkwake.tracking.processor import ShardProcessor
from scenario import scenario

pytestmark = pytest.mark.integration

TTL_MS = 600
RENEW_MS = 150


def worker(
    client: aioredis.Redis,
    engine: AsyncEngine,
    name: str,
    sink: PositionSink = insert_positions,
) -> Tracker:
    consumer = ShardConsumer(client, STREAMS, name, count=READ_COUNT, block_ms=50)
    return Tracker(
        consumer,
        engine,
        CheckpointStore(client, GROUP),
        lambda: ShardProcessor(CFG),
        EventPublisher(client),
        sink,
        leases=LeaseStore(client, name, TTL_MS),
        renew_ms=RENEW_MS,
    )


@contextlib.asynccontextmanager
async def running(*trackers: Tracker) -> AsyncIterator[list[asyncio.Task[Any]]]:
    tasks = [asyncio.create_task(t.run()) for t in trackers]
    try:
        yield tasks
    finally:
        for task in tasks:
            task.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)


async def until(
    condition: Callable[[], bool | Coroutine[Any, Any, bool]],
    what: str,
    within_s: float = 15.0,
    watching: list[asyncio.Task[Any]] | None = None,
) -> None:
    deadline = asyncio.get_running_loop().time() + within_s
    while True:
        result = condition()
        if await result if isinstance(result, Coroutine) else result:
            return
        for task in watching or []:
            if task.done() and not task.cancelled() and task.exception() is not None:
                exc = task.exception()
                if not isinstance(exc, ConnectionError):  # the planned kill is expected
                    raise AssertionError(f"worker died while waiting for {what}") from exc
        assert asyncio.get_running_loop().time() < deadline, f"timed out waiting for {what}"
        await asyncio.sleep(0.05)


async def consumed(client: aioredis.Redis) -> bool:
    """Every entry delivered and acknowledged: no lag, nothing pending."""
    for stream in STREAMS:
        [group] = [g for g in await client.xinfo_groups(stream) if g["name"] == GROUP.encode()]
        if group["lag"] != 0 or group["pending"] != 0:
            return False
    return True


# ------------------------------------------------------------------ the lease itself


async def test_lease_is_exclusive_until_it_expires_and_every_acquire_bumps_the_epoch(
    redis_async: aioredis.Redis,
) -> None:
    a, b = LeaseStore(redis_async, "a", ttl_ms=300), LeaseStore(redis_async, "b", ttl_ms=300)

    assert await a.acquire(0) == 1
    assert await b.acquire(0) is None  # held
    assert await a.renew(0)
    assert not await b.renew(0)
    assert not await b.release(0)  # not yours to give back
    assert await redis_async.get(epoch_key(0)) == b"1"  # a refused acquire changes nothing

    await asyncio.sleep(0.4)  # a stops renewing: the lease expires by itself
    assert await redis_async.get(lease_key(0)) is None
    assert await b.acquire(0) == 2  # the new owner holds a newer token...
    assert not await a.renew(0)  # ...and the old one learns it on its next renewal
    assert await b.acquire(0) == 3  # a restart under the same id re-acquires, and is fenced off
    assert await b.release(0)
    assert await a.acquire(0) == 4


async def test_heartbeats_count_live_workers_and_expire(redis_async: aioredis.Redis) -> None:
    a, b = LeaseStore(redis_async, "a", ttl_ms=300), LeaseStore(redis_async, "b", ttl_ms=300)
    await a.heartbeat()
    await b.heartbeat()
    assert await a.live_workers() == 2
    await b.forget()
    assert await a.live_workers() == 1
    await asyncio.sleep(0.4)
    assert await a.live_workers() == 0
    assert await redis_async.exists(heartbeat_key("a")) == 0


# ------------------------------------------------------------------ takeover and poison


async def test_a_new_owner_reclaims_what_the_dead_one_had_in_flight(
    redis_sync: redis.Redis, redis_async: aioredis.Redis
) -> None:
    total = await asyncio.to_thread(produce, redis_sync, scenario())
    dead = ShardConsumer(redis_async, STREAMS, "dead", count=READ_COUNT, block_ms=50)
    await dead.ensure_groups()
    await dead.assign(STREAMS[0])
    delivered = await dead.read()  # delivered, never acked: it died here
    assert delivered
    assert total > 0

    heir = ShardConsumer(redis_async, STREAMS, "heir", count=READ_COUNT, block_ms=50)
    claimed = await heir.assign(STREAMS[0])

    assert [e.entry_id for e in claimed] == [e.entry_id for e in delivered]
    assert all(e.fields is not None for e in claimed)
    owners = await redis_async.xpending(STREAMS[0], GROUP)
    assert owners["consumers"] == [{"name": b"heir", "pending": len(delivered)}]


async def test_a_poison_entry_is_dead_lettered_instead_of_retried_forever(
    redis_sync: redis.Redis, redis_async: aioredis.Redis
) -> None:
    await asyncio.to_thread(produce, redis_sync, scenario()[:1])  # one heartbeat or fix
    stream = next(s for s in STREAMS if redis_sync.xlen(s))
    consumer = ShardConsumer(
        redis_async, STREAMS, "w", count=READ_COUNT, block_ms=50, max_deliveries=5
    )
    await consumer.ensure_groups()
    await consumer.assign(stream)
    [entry] = await consumer.read()  # delivery 1

    for claim in range(2, 6):  # deliveries 2..5: still within the limit
        [again] = await consumer.assign(stream)
        assert again.entry_id == entry.entry_id, f"claim {claim}"
    assert await consumer.assign(stream) == []  # delivery 6 > 5: parked, not returned

    assert consumer.poisoned == 1
    assert await pending(redis_async) == 0  # acked, so it is never delivered again
    dead = await redis_async.xrange(DEADLETTER_STREAM)
    assert dead is not None
    [(_, fields)] = dead
    assert fields is not None
    assert fields[b"id"] == entry.entry_id.encode()
    assert b"delivered 6 times" in fields[b"error"]


# ------------------------------------------------------------------ N trackers


async def test_two_trackers_split_the_shards_by_fair_share(
    redis_async: aioredis.Redis, engine: AsyncEngine
) -> None:
    a, b = worker(redis_async, engine, "a"), worker(redis_async, engine, "b")
    async with running(a) as tasks:
        await until(
            lambda: a.owned_shards == list(range(K)), "a to own every shard", watching=tasks
        )
        async with running(b):
            # b joins: a gives back the surplus above ceil(8/2), b picks it up.
            await until(
                lambda: len(a.owned_shards) == 4 and len(b.owned_shards) == 4,
                "a 4/4 split",
            )
            assert sorted(a.owned_shards + b.owned_shards) == list(range(K))  # disjoint, complete
            assert a.stats.released == 4
            assert b.stats.acquired == 4

            # Every shard has exactly one lease, held by its tracker.
            for shard in range(K):
                owner = b"a" if shard in a.owned_shards else b"b"
                assert await redis_async.get(lease_key(shard)) == owner


async def test_chaos_kill_one_of_two_the_survivor_takes_over_and_the_events_are_identical(
    redis_sync: redis.Redis, redis_async: aioredis.Redis, engine: AsyncEngine
) -> None:
    expected_state, expected_notices, _ = await clean_run(redis_sync, redis_async, engine)

    # `victim` dies at its 4th database commit, with a batch delivered and never acked.
    victim = worker(redis_async, engine, "victim", sink=CrashingSink(3))
    survivor = worker(redis_async, engine, "survivor")
    async with running(victim, survivor) as tasks:
        await until(
            lambda: len(victim.owned_shards) == 4 and len(survivor.owned_shards) == 4,
            "a 4/4 split before any input",
            watching=tasks,
        )
        victims_shards = victim.owned_shards
        await asyncio.to_thread(produce, redis_sync, scenario())

        with pytest.raises(ConnectionError, match="killed before commit"):
            await asyncio.wait_for(tasks[0], 15)
        assert await pending(redis_async) > 0  # the dead worker's in-flight batch
        killed_at = time.monotonic()
        assert victims_shards == sorted(victims_shards)

        # Its leases lapse, its heartbeat lapses (so fair share becomes 8), the survivor takes
        # the shards, XAUTOCLAIMs the in-flight entries and resumes from the checkpoints.
        await until(
            lambda: survivor.owned_shards == list(range(K)),
            "the survivor to own every shard",
            watching=tasks,
        )
        failover_s = time.monotonic() - killed_at
        print(f"failover: {failover_s:.2f} s (lease TTL {TTL_MS} ms, renew {RENEW_MS} ms)")
        assert failover_s < 3 * TTL_MS / 1000  # TTL + one maintenance round, with slack
        await until(lambda: consumed(redis_async), "all entries acknowledged", watching=tasks)
        await survivor.drain()  # a finite input ends here, as in a clean run

        assert survivor.stats.claimed > 0  # XAUTOCLAIM recovered the victim's pending entries
        assert survivor.stats.restored >= 4  # the victim's shards came from its checkpoints
        for shard in victims_shards:
            assert int(await redis_async.get(epoch_key(shard)) or 0) >= 2  # a new fencing token
            checkpoint = await redis_async.get(checkpoint_key(shard))
            assert checkpoint is not None

    assert await db_state(engine) == expected_state  # the event diff is empty
    assert await notices(redis_async) == expected_notices
    assert await pending(redis_async) == 0


async def test_a_stopped_worker_hands_its_shards_over_without_waiting_for_the_ttl(
    redis_sync: redis.Redis, redis_async: aioredis.Redis, engine: AsyncEngine
) -> None:
    a, b = worker(redis_async, engine, "a"), worker(redis_async, engine, "b")
    async with running(a, b) as tasks:
        await until(
            lambda: len(a.owned_shards) == 4 and len(b.owned_shards) == 4,
            "a 4/4 split",
            watching=tasks,
        )
        tasks[0].cancel()  # stop a's loop (else its next maintenance would take shards back)
        await asyncio.gather(tasks[0], return_exceptions=True)
        await a.release_all()  # graceful: leases and heartbeat go now
        assert await redis_async.exists(heartbeat_key("a")) == 0
        for shard in range(K):
            assert await redis_async.get(lease_key(shard)) in (None, b"b")
        await until(lambda: b.owned_shards == list(range(K)), "b to own all", watching=tasks)
