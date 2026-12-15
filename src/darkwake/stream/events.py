"""Publish event notices to the ``events`` stream (DESIGN §3.2).

Order in the tracker (the order is the correctness argument, §5.2):

    1. COMMIT the event rows            Postgres is the source of truth
    2. XADD the notices                 a live-push convenience, rebuildable from Postgres
    3. XACK the input batch

A crash between 1 and 2 loses no data: the input is still pending, is re-delivered, the
rows hit ``ON CONFLICT`` and the notices are published then. The cost is that a crash
between 2 and 3 publishes a notice *twice*. That is deliberate (at-least-once, like every
other hop): the notice carries the deterministic ``id``, so the consumer dedupes on it.
So we publish every event of a batch, not only the newly inserted ones: "only the new ones"
would turn the 1-2 crash window into a *lost* notification.

``MAXLEN ~`` is right here although it is banned on ``ais.raw``: nothing is acknowledged
on this stream (consumers use plain ``XREAD`` and the API reads history from Postgres), so
there is no unconsumed backlog to protect, only memory to bound.
"""

from collections.abc import Sequence

import redis.asyncio as aioredis

from darkwake.domain.events import AnomalyEvent
from darkwake.stream.codec import PAYLOAD_FIELD, encode_event

EVENTS_STREAM = "events"
DEFAULT_MAXLEN = 10_000


class EventPublisher:
    def __init__(self, client: aioredis.Redis, maxlen: int = DEFAULT_MAXLEN) -> None:
        if maxlen < 1:
            raise ValueError(f"maxlen must be >= 1, got {maxlen}")
        self._client = client
        self._maxlen = maxlen

    async def publish(self, events: Sequence[AnomalyEvent]) -> int:
        """XADD one pipelined round trip. Returns the number of entries sent."""
        if not events:
            return 0
        async with self._client.pipeline(transaction=False) as pipe:
            for event in events:
                pipe.xadd(
                    EVENTS_STREAM,
                    {PAYLOAD_FIELD: encode_event(event)},
                    maxlen=self._maxlen,
                    approximate=True,
                )
            await pipe.execute()
        return len(events)
