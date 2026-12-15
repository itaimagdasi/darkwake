"""Consumer-group reading of the shard streams (DESIGN §3.3).

Redis keeps a Pending Entries List (PEL) per consumer: everything delivered but not yet
XACKed. A consumer reads only the shards it *owns* (the lease decides that, ``lease.py``).
When it takes a shard, :meth:`ShardConsumer.assign` first **claims everything pending on it**
with ``XAUTOCLAIM``, whoever it was delivered to (a dead worker, a previous run of this one),
and hands those entries back to be processed before anything new is read with ``>``.

Why ``min-idle = 0`` and not the lease TTL (§3.3 step 3 as first written): the lease is the
authority. Once we hold it, nobody else may process the shard, so every pending entry is by
definition abandoned. An idle threshold would only *miss* entries delivered a moment before
the old owner died, whose lease can expire less than a TTL after that delivery.

Delivery is at-least-once: an entry is acked only after its effects are committed, so a
crash between commit and ack re-delivers it. That is safe because every effect is
idempotent (DESIGN P4). XAUTOCLAIM bumps an entry's delivery counter, which is how a
**poison** entry (one that kills its worker every time) is recognised: past
``max_deliveries`` it is copied to the dead-letter stream and acked instead of retried.
"""

import asyncio
from collections import defaultdict
from collections.abc import Sequence
from dataclasses import dataclass
from typing import Any, cast

import redis.asyncio as aioredis
from redis.exceptions import ResponseError

GROUP = "trackers"
DEADLETTER_STREAM = "deadletter"
MAX_DELIVERIES = 5


@dataclass(frozen=True, slots=True)
class Entry:
    stream: str
    entry_id: str
    # None when the entry was deleted/trimmed while still pending.
    fields: dict[bytes, bytes] | None


def _text(value: bytes | str) -> str:
    return value.decode() if isinstance(value, bytes) else value


def _id_key(entry_id: str) -> tuple[int, int]:
    ms, _, seq = entry_id.partition("-")
    return int(ms), int(seq or 0)


def parse_reply(reply: Any) -> list[Entry]:
    """Normalise XREADGROUP's reply: RESP2 gives a list of pairs, RESP3 a dict."""
    if not reply:
        return []
    items = reply.items() if isinstance(reply, dict) else reply
    return [
        Entry(_text(stream), _text(entry_id), fields)
        for stream, messages in items
        for entry_id, fields in messages
    ]


class ShardConsumer:
    def __init__(
        self,
        client: aioredis.Redis,
        streams: Sequence[str],
        consumer: str,
        group: str = GROUP,
        count: int = 500,
        block_ms: int = 1000,
        max_deliveries: int = MAX_DELIVERIES,
    ) -> None:
        self._client = client
        self._streams = list(streams)  # every shard that exists; ``_owned`` is what we read
        self._owned: list[str] = []
        self._consumer = consumer
        self._group = group
        self._count = count
        self._block_ms = block_ms
        self._max_deliveries = max_deliveries
        self.poisoned = 0  # entries moved to the dead-letter stream for too many deliveries

    @property
    def client(self) -> aioredis.Redis:
        return self._client

    @property
    def streams(self) -> list[str]:
        return list(self._streams)

    @property
    def owned(self) -> list[str]:
        return list(self._owned)

    @property
    def group(self) -> str:
        return self._group

    async def ensure_groups(self) -> None:
        """Create the group on every stream, reading from the very beginning (ID 0).

        ID ``0`` instead of ``$``: ``$`` means "only entries added after now", which would
        silently skip everything the ingestor wrote before the tracker started.
        """
        for stream in self._streams:
            try:
                await self._client.xgroup_create(stream, self._group, id="0", mkstream=True)
            except ResponseError as exc:
                if "BUSYGROUP" not in str(exc):  # group already exists: fine
                    raise

    async def assign(self, stream: str) -> list[Entry]:
        """Start reading ``stream``; returns what was pending on it, to process first."""
        if stream not in self._owned:
            self._owned.append(stream)
        return await self._claim_pending(stream)

    def unassign(self, stream: str) -> None:
        if stream in self._owned:
            self._owned.remove(stream)

    async def read(self) -> list[Entry]:
        """New entries of the shards we own (the pending ones came with :meth:`assign`)."""
        if not self._owned:
            await asyncio.sleep(self._block_ms / 1000)  # XREADGROUP needs at least one stream
            return []
        reply = await self._client.xreadgroup(
            self._group,
            self._consumer,
            dict.fromkeys(self._owned, ">"),
            count=self._count,
            block=self._block_ms,
        )
        return parse_reply(reply)

    async def _claim_pending(self, stream: str) -> list[Entry]:
        entries: list[Entry] = []
        cursor: bytes | str = "0-0"
        while True:
            reply = await self._client.xautoclaim(
                stream, self._group, self._consumer, 0, start_id=cursor, count=self._count
            )
            cursor = reply[0]
            entries += [Entry(stream, _text(i), f) for i, f in reply[1]]
            if len(reply) > 2:  # Redis >= 7: ids deleted while pending (already dropped)
                entries += [Entry(stream, _text(i), None) for i in reply[2]]
            if _text(cursor) == "0-0":
                break
        return await self._without_poison(stream, entries)

    async def _without_poison(self, stream: str, entries: list[Entry]) -> list[Entry]:
        live = [e.entry_id for e in entries if e.fields is not None]
        if not live:
            return entries
        # The id range is only a bounding box; ``delivered`` is then looked up by exact id.
        # Counts include the claim just made (XAUTOCLAIM increments the delivery counter).
        rows = await self._client.xpending_range(
            stream,
            self._group,
            min=min(live, key=_id_key),
            max=max(live, key=_id_key),
            count=len(live),
            consumername=self._consumer,
        )
        delivered = {
            _text(cast(bytes | str, r["message_id"])): int(r["times_delivered"]) for r in rows
        }
        dropped: set[str] = set()
        for entry in entries:
            times = delivered.get(entry.entry_id, 0)
            if times > self._max_deliveries:
                await self.deadletter(entry, f"delivered {times} times")
                await self._client.xack(stream, self._group, entry.entry_id)
                self.poisoned += 1
                dropped.add(entry.entry_id)
        return [e for e in entries if e.entry_id not in dropped]

    async def ack(self, entries: Sequence[Entry]) -> None:
        by_stream: dict[str, list[str]] = defaultdict(list)
        for entry in entries:
            by_stream[entry.stream].append(entry.entry_id)
        if not by_stream:
            return
        pipe = self._client.pipeline(transaction=False)
        for stream, ids in by_stream.items():
            pipe.xack(stream, self._group, *ids)
        await pipe.execute()

    async def deadletter(self, entry: Entry, error: str) -> None:
        """Park an entry that can never be processed (retrying won't help) for a human.

        Called *before* the entry is acked: a crash in between re-delivers it and it is
        dead-lettered twice. A duplicate in the dead-letter stream beats a lost entry.
        """
        payload = (entry.fields or {}).get(b"d", b"")
        await self._client.xadd(
            DEADLETTER_STREAM,
            {"stream": entry.stream, "id": entry.entry_id, "error": error, "d": payload},
        )
