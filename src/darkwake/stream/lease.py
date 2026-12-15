"""Shard leases and worker heartbeats (DESIGN §3.3).

Two keys per shard decide who may work on it:

    lease:shard:{k}   = worker_id   SET NX PX ttl, renewed by its owner      who owns it *now*
    epoch:shard:{k}   = integer     INCR on every successful acquire         fencing token

The lease alone cannot make a shard single-writer. A worker can be paused (GC, a stalled
VM, a network partition) for longer than the TTL and then resume believing it still owns
the shard. Its lease has expired and someone else holds a newer one, but it does not know.
That is why every acquire also bumps the *epoch*, and the checkpoint+XACK script
(``checkpoint.py``) refuses to run for any epoch but the current one: the pause cannot
turn into an overwritten checkpoint. The lease says who *should* work; the epoch makes
sure a stale worker *cannot* do damage.

Acquire is one Lua script (``SET NX`` and ``INCR`` together): a crash between the two would
leave an owner whose token is not the current one. The owner may re-acquire its own lease
(a restart under the same worker id does not have to wait out its previous incarnation's
TTL), which still bumps the epoch, so the previous incarnation is fenced. Worker ids must
therefore be unique among live workers.

Fair share: each worker publishes ``hb:worker:{id}`` (PX ttl). The live count is the number
of those keys, and a worker holds at most ``ceil(K / live)`` shards: it takes free ones up
to that, and gives back the surplus when a newcomer appears. A dead worker's heartbeat and
leases expire on their own: the survivor sees fewer workers and a bigger share.
"""

import math

import redis.asyncio as aioredis

from darkwake.stream.checkpoint import epoch_key  # the key lives with the script that checks it

HEARTBEAT_PREFIX = "hb:worker:"

_ACQUIRE_LUA = """
local owner = redis.call('GET', KEYS[1])
if owner == false or owner == ARGV[1] then
  redis.call('SET', KEYS[1], ARGV[1], 'PX', ARGV[2])
  return redis.call('INCR', KEYS[2])
end
return -1
"""

_RENEW_LUA = """
if redis.call('GET', KEYS[1]) == ARGV[1] then
  return redis.call('PEXPIRE', KEYS[1], ARGV[2])
end
return 0
"""

_RELEASE_LUA = """
if redis.call('GET', KEYS[1]) == ARGV[1] then
  return redis.call('DEL', KEYS[1])
end
return 0
"""


def lease_key(shard: int) -> str:
    return f"lease:shard:{shard}"


def heartbeat_key(worker_id: str) -> str:
    return f"{HEARTBEAT_PREFIX}{worker_id}"


def fair_share(shard_count: int, live_workers: int) -> int:
    """The most shards one worker should hold: ``ceil(K / live)``, and at least one worker."""
    return math.ceil(shard_count / max(1, live_workers))


class LeaseStore:
    def __init__(self, client: aioredis.Redis, worker_id: str, ttl_ms: int = 15_000) -> None:
        if ttl_ms < 1:
            raise ValueError("ttl_ms must be >= 1")
        self._client = client
        self.worker_id = worker_id
        self.ttl_ms = ttl_ms
        self._acquire = client.register_script(_ACQUIRE_LUA)
        self._renew = client.register_script(_RENEW_LUA)
        self._release = client.register_script(_RELEASE_LUA)

    async def acquire(self, shard: int) -> int | None:
        """Take a free shard (or our own): its new epoch, or None if someone else holds it."""
        epoch = int(
            await self._acquire(
                keys=[lease_key(shard), epoch_key(shard)], args=[self.worker_id, self.ttl_ms]
            )
        )
        return None if epoch < 0 else epoch

    async def renew(self, shard: int) -> bool:
        """Extend our lease; False means it expired or someone else holds it: stop the shard."""
        renewed = await self._renew(keys=[lease_key(shard)], args=[self.worker_id, self.ttl_ms])
        return int(renewed) == 1

    async def release(self, shard: int) -> bool:
        """Give the shard back now (only if still ours), instead of waiting for the TTL."""
        released = await self._release(keys=[lease_key(shard)], args=[self.worker_id])
        return int(released) == 1

    async def heartbeat(self) -> None:
        await self._client.set(heartbeat_key(self.worker_id), "1", px=self.ttl_ms)

    async def forget(self) -> None:
        """Remove our heartbeat (graceful stop), so the others rebalance at once."""
        await self._client.delete(heartbeat_key(self.worker_id))

    async def live_workers(self) -> int:
        count = 0
        async for _ in self._client.scan_iter(match=f"{HEARTBEAT_PREFIX}*", count=100):
            count += 1
        return count
