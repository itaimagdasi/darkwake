"""Shard checkpoints, committed atomically with the XACK (DESIGN §3.3 step 5, §5.2).

A checkpoint is "the shard state after every entry up to ``last_id``". It is only true if
those entries are acknowledged *at the same moment* it is written:

* state saved, entries not acked  -> on restart the entries are re-delivered and applied a
  second time to a state that already contains them (double counting, wrong events);
* entries acked, state not saved  -> on restart the old state never sees them (lost fixes,
  missed gaps).

So both happen in **one Lua script**: Redis runs a script atomically, nothing interleaves,
and a crash lands either before it (neither) or after it (both). Never in between.

The script first compares ``epoch:shard:{k}`` with the epoch this worker got when it took
the shard. A worker that has been replaced (a zombie: paused, partitioned, lease expired)
holds an older epoch, its script refuses, and it can neither overwrite the newer owner's
checkpoint with older state nor ack entries it no longer owns. Phase 1 has no leases yet
(that is slice 3.1), but taking a shard already bumps the epoch, so a second tracker
started on the same shards fences the first instead of silently racing it.

Encoding: compact JSON (orjson), the same choice as the stream payloads (D7): readable with
``redis-cli GET ckpt:shard:0``. The design sketched msgpack; JSON keeps the dependency set
and the debugging story unchanged, and the measured size and encode time are small next to
the batch's database work (see the slice notes).
"""

from collections.abc import Sequence
from dataclasses import dataclass
from typing import Any

import orjson
import redis.asyncio as aioredis

from darkwake.stream.sharding import raw_stream

CHECKPOINT_VERSION = 1

# Lua's unpack() has a C-stack limit (~8000 values), so ids are acked in chunks.
_COMMIT_LUA = """
if redis.call('GET', KEYS[1]) ~= ARGV[1] then
  return -1
end
redis.call('SET', KEYS[2], ARGV[2])
local acked = 0
for i = 4, #ARGV, 1000 do
  acked = acked + redis.call('XACK', KEYS[3], ARGV[3], unpack(ARGV, i, math.min(i + 999, #ARGV)))
end
return acked
"""


def checkpoint_key(shard: int) -> str:
    return f"ckpt:shard:{shard}"


def epoch_key(shard: int) -> str:
    return f"epoch:shard:{shard}"


class FencedError(RuntimeError):
    """Another worker took the shard (its epoch is newer): stop and drop the state."""


class CheckpointVersionError(ValueError):
    """A checkpoint written by an incompatible version of this code."""


@dataclass(frozen=True, slots=True)
class Checkpoint:
    epoch: int  # of the worker that wrote it (diagnostics: who last owned the shard)
    last_id: str | None  # newest stream entry whose effects are in ``state``
    state: Any  # the processor snapshot, JSON-shaped


def encode_checkpoint(checkpoint: Checkpoint) -> bytes:
    return orjson.dumps(
        {
            "v": CHECKPOINT_VERSION,
            "epoch": checkpoint.epoch,
            "last_id": checkpoint.last_id,
            "state": checkpoint.state,
        }
    )


def decode_checkpoint(payload: bytes | str) -> Checkpoint:
    data = orjson.loads(payload)
    if data.get("v") != CHECKPOINT_VERSION:
        raise CheckpointVersionError(f"checkpoint v={data.get('v')!r}")
    return Checkpoint(epoch=int(data["epoch"]), last_id=data["last_id"], state=data["state"])


def parse_entry_id(entry_id: str) -> tuple[int, int]:
    """``"1717243200000-3"`` -> ``(1717243200000, 3)``: stream ids order as int pairs.

    Comparing the strings would be wrong: ``"9-0" > "10-0"``.
    """
    ms, _, seq = entry_id.partition("-")
    return int(ms), int(seq or 0)


class CheckpointStore:
    def __init__(self, client: aioredis.Redis, group: str) -> None:
        self._client = client
        self._group = group
        self._commit = client.register_script(_COMMIT_LUA)
        self.bytes_written = 0

    async def acquire(self, shard: int) -> int:
        """Take the shard: bump its epoch (the fencing token). Returns the new epoch."""
        return int(await self._client.incr(epoch_key(shard)))

    async def load(self, shard: int) -> Checkpoint | None:
        payload = await self._client.get(checkpoint_key(shard))
        return None if payload is None else decode_checkpoint(payload)

    async def commit(
        self, shard: int, epoch: int, checkpoint: Checkpoint, entry_ids: Sequence[str]
    ) -> int:
        """Write the checkpoint and XACK ``entry_ids``, atomically. Returns entries acked.

        Raises :class:`FencedError` (having written nothing) if the shard's epoch moved.
        """
        payload = encode_checkpoint(checkpoint)
        result = await self._commit(
            keys=[epoch_key(shard), checkpoint_key(shard), raw_stream(shard)],
            args=[epoch, payload, self._group, *entry_ids],
        )
        if int(result) < 0:
            raise FencedError(f"shard {shard}: epoch {epoch} is no longer current")
        self.bytes_written += len(payload)
        return int(result)


RENDEZVOUS_EPOCH_KEY = "epoch:rdv"
RENDEZVOUS_CHECKPOINT_KEY = "ckpt:rdv"


class StageCheckpointStore:
    """Checkpoint + XACK for a single-instance stage (the rendezvous stage, D4, §5.2).

    The same Lua script and the same atomicity argument as :class:`CheckpointStore`, with
    one key set instead of one per shard. Single instance, so no lease: starting a second
    instance bumps the epoch, which fences the first (its next commit raises
    :class:`FencedError` and it must stop). Running two at once is a deployment mistake;
    the fence makes it fail loudly instead of corrupting state.
    """

    def __init__(
        self,
        client: aioredis.Redis,
        group: str,
        stream: str,
        epoch: str = RENDEZVOUS_EPOCH_KEY,
        checkpoint: str = RENDEZVOUS_CHECKPOINT_KEY,
    ) -> None:
        self._client = client
        self._group = group
        self._stream = stream
        self._epoch_key = epoch
        self._checkpoint_key = checkpoint
        self._commit = client.register_script(_COMMIT_LUA)
        self.bytes_written = 0

    async def acquire(self) -> int:
        return int(await self._client.incr(self._epoch_key))

    async def load(self) -> Checkpoint | None:
        payload = await self._client.get(self._checkpoint_key)
        return None if payload is None else decode_checkpoint(payload)

    async def commit(self, epoch: int, checkpoint: Checkpoint, entry_ids: Sequence[str]) -> int:
        payload = encode_checkpoint(checkpoint)
        result = await self._commit(
            keys=[self._epoch_key, self._checkpoint_key, self._stream],
            args=[epoch, payload, self._group, *entry_ids],
        )
        if int(result) < 0:
            raise FencedError(f"{self._stream}: epoch {epoch} is no longer current")
        self.bytes_written += len(payload)
        return int(result)
