"""Fan-out of live event frames to WebSocket clients, with backpressure (DESIGN §7.1).

One producer (the Redis feed task), many consumers (one task per connected client). The
rule that matters: **publishing never waits for a consumer.** Each client has its own
bounded queue, and ``publish`` only does ``put_nowait``. If a client's queue is full, that
client is too slow, and it is *dropped* (the connection closes with 1013 "try again later")
instead of making the producer wait. Waiting would let one stalled phone hold up every other
client; an unbounded queue would trade that for unbounded memory. Dropping bounds both, and
the client recovers by reconnecting, which replays the latest events from the database.

Pure asyncio, no I/O: it is tested with fake sockets.
"""

import asyncio
from dataclasses import dataclass, field


@dataclass(frozen=True, slots=True)
class Frame:
    """A message ready to send, plus what the sender needs to filter without re-parsing."""

    id: str
    op: str  # "open" | "close"
    payload: str  # the JSON text sent over the socket


@dataclass(eq=False, slots=True)
class Subscription:
    queue: asyncio.Queue[Frame]
    dropped: asyncio.Event = field(default_factory=asyncio.Event)


class EventHub:
    def __init__(self, queue_size: int) -> None:
        if queue_size < 1:
            raise ValueError(f"queue_size must be >= 1, got {queue_size}")
        self._queue_size = queue_size
        self._subs: set[Subscription] = set()
        self.published = 0
        self.dropped_total = 0  # clients disconnected for being slow

    @property
    def subscriber_count(self) -> int:
        return len(self._subs)

    def subscribe(self) -> Subscription:
        sub = Subscription(asyncio.Queue(self._queue_size))
        self._subs.add(sub)
        return sub

    def unsubscribe(self, sub: Subscription) -> None:
        self._subs.discard(sub)

    def publish(self, frame: Frame) -> None:
        """Offer ``frame`` to every client; never blocks, never raises for a slow client."""
        self.published += 1
        for sub in tuple(self._subs):  # a copy: dropping mutates the set
            try:
                sub.queue.put_nowait(frame)
            except asyncio.QueueFull:
                self._subs.discard(sub)
                sub.dropped.set()
                self.dropped_total += 1
