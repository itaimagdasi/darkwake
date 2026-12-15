"""Consumer-group reading of the shard streams (DESIGN §3.3).

Phase 1: one tracker statically owns all K shards under a *stable* consumer name. Redis
keeps a Pending Entries List (PEL) per consumer: everything delivered but not yet XACKed.
On start we first re-read our own PEL (ID ``0``), then switch to new entries (``>``). A
tracker that crashed mid-batch therefore re-processes exactly what it had in flight.

(Takeover by a *different* consumer, with leases and XAUTOCLAIM, is Phase 3.)

Delivery is at-least-once: an entry is acked only after its effects are committed, so a
crash between commit and ack re-delivers it. That is safe because every effect is
idempotent (DESIGN P4).
"""

from collections import defaultdict
from collections.abc import Sequence
from dataclasses import dataclass
from typing import Any

import redis.asyncio as aioredis
from redis.exceptions import ResponseError

GROUP = "trackers"
DEADLETTER_STREAM = "deadletter"


@dataclass(frozen=True, slots=True)
class Entry:
    stream: str
    entry_id: str
    # None when the entry was deleted/trimmed while still pending in our PEL.
    fields: dict[bytes, bytes] | None


def _text(value: bytes | str) -> str:
    return value.decode() if isinstance(value, bytes) else value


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
    ) -> None:
        self._client = client
        self._streams = list(streams)
        self._consumer = consumer
        self._group = group
        self._count = count
        self._block_ms = block_ms
        self._draining_pending = True

    @property
    def client(self) -> aioredis.Redis:
        return self._client

    @property
    def streams(self) -> list[str]:
        return list(self._streams)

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

    async def read(self) -> list[Entry]:
        """Our own pending entries first (until none are left), then new ones."""
        if self._draining_pending:
            entries = await self._xreadgroup("0", block_ms=None)
            if entries:
                return entries
            self._draining_pending = False
        return await self._xreadgroup(">", block_ms=self._block_ms)

    async def _xreadgroup(self, last_id: str, block_ms: int | None) -> list[Entry]:
        reply = await self._client.xreadgroup(
            self._group,
            self._consumer,
            dict.fromkeys(self._streams, last_id),
            count=self._count,
            block=block_ms,
        )
        return parse_reply(reply)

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

        Called *before* the batch is acked: a crash in between re-delivers the entry and it
        is dead-lettered twice. A duplicate in the dead-letter stream beats a lost entry.
        """
        payload = (entry.fields or {}).get(b"d", b"")
        await self._client.xadd(
            DEADLETTER_STREAM,
            {"stream": entry.stream, "id": entry.entry_id, "error": error, "d": payload},
        )
