"""Background task: the ``events`` stream into the hub (DESIGN §7.1).

Plain ``XREAD`` (no consumer group): every API process must see every notice, and nothing
is acknowledged. History comes from Postgres, so this only has to be *live*: starting at the
newest entry is correct, and an entry missed while the feed was down is still in the
snapshot a client gets on connect.

Trackers publish at-least-once (stream/events.py), so the same notice can arrive twice. We
drop repeats here, once, instead of in every client; the dedupe key is ``(id, op)``, because
an event legitimately appears twice, as ``open`` and then as ``close``.
"""

import asyncio
from collections import OrderedDict
from typing import cast

import redis.asyncio as aioredis
from redis.exceptions import RedisError

from darkwake.api.hub import EventHub, Frame
from darkwake.api.schemas import event_message_from_notice
from darkwake.observability.logging import get_logger
from darkwake.stream.codec import PAYLOAD_FIELD, decode_event
from darkwake.stream.consumer import parse_reply
from darkwake.stream.events import EVENTS_STREAM

log = get_logger(__name__)

DEDUPE_MEMORY = 10_000
RETRY_DELAY_S = 1.0


class EventFeed:
    def __init__(self, client: aioredis.Redis, hub: EventHub, dedupe_memory: int = DEDUPE_MEMORY):
        self._client = client
        self._hub = hub
        self._seen: OrderedDict[tuple[str, str], None] = OrderedDict()
        self._memory = dedupe_memory
        self.ready = asyncio.Event()  # set once the start position is fixed (tests wait on it)
        self.skipped_duplicates = 0
        self.skipped_undecodable = 0

    def handle(self, payload: bytes) -> Frame | None:
        """One stream entry to one frame, or None (undecodable, or a repeat)."""
        try:
            message = event_message_from_notice(decode_event(payload))
        except (ValueError, KeyError, TypeError) as exc:
            # One bad entry must not stop the feed; it is counted and logged, not retried.
            self.skipped_undecodable += 1
            log.warning("feed_undecodable", error=type(exc).__name__)
            return None
        key = (str(message.id), message.op)
        if key in self._seen:
            self.skipped_duplicates += 1
            return None
        self._seen[key] = None
        if len(self._seen) > self._memory:
            self._seen.popitem(last=False)
        return Frame(id=key[0], op=message.op, payload=message.model_dump_json())

    async def _start_id(self) -> str:
        """The newest entry's id: ``$`` must be resolved once, or entries added between two
        reads would be skipped (each ``$`` read means "newer than *now*")."""
        newest = await self._client.xrevrange(EVENTS_STREAM, count=1)
        newest_id = cast(bytes | str, newest[0][0]) if newest else "0-0"
        return newest_id.decode() if isinstance(newest_id, bytes) else newest_id

    async def run(self, block_ms: int = 1000, count: int = 100) -> None:
        last_id: str | None = None
        while True:
            try:
                if last_id is None:
                    last_id = await self._start_id()
                    self.ready.set()
                reply = await self._client.xread(
                    {EVENTS_STREAM: last_id}, count=count, block=block_ms
                )
                for entry in parse_reply(reply):
                    last_id = entry.entry_id
                    if entry.fields is None or PAYLOAD_FIELD.encode() not in entry.fields:
                        continue
                    frame = self.handle(entry.fields[PAYLOAD_FIELD.encode()])
                    if frame is not None:
                        self._hub.publish(frame)
            except (RedisError, OSError) as exc:
                # Redis down or restarting: back off and resume from last_id, so nothing the
                # stream still holds is skipped.
                log.warning("feed_redis_error", error=type(exc).__name__)
                await asyncio.sleep(RETRY_DELAY_S)
