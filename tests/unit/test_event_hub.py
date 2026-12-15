"""Hub backpressure and the per-client handler, with fake sockets: no network, no Redis."""

import asyncio

import pytest
from fastapi import WebSocketDisconnect

from darkwake.api.hub import EventHub, Frame
from darkwake.api.ws import CLOSE_TRY_AGAIN_LATER, Outcome, serve_subscriber

CLOSE_TIMEOUT = 0.2


def frame(i: int, op: str = "open", event_id: str | None = None) -> Frame:
    return Frame(id=event_id or f"e{i}", op=op, payload=f'{{"n":{i}}}')


class FakeSocket:
    """A client. ``stalled`` makes ``send_text`` hang like a full TCP buffer would."""

    def __init__(self, stalled: bool = False, close_hangs: bool = False) -> None:
        self.sent: list[str] = []
        self.close_code: int | None = None
        self._stalled = stalled
        self._close_hangs = close_hangs
        self._gone = asyncio.Event()
        self._sent_event = asyncio.Event()

    async def send_text(self, data: str) -> None:
        if self._stalled:
            await asyncio.Event().wait()  # never returns
        self.sent.append(data)
        self._sent_event.set()

    async def receive_text(self) -> str:
        await self._gone.wait()
        raise WebSocketDisconnect(1001)

    async def close(self, code: int = 1000) -> None:
        if self._close_hangs:
            await asyncio.Event().wait()
        self.close_code = code

    def disconnect(self) -> None:
        self._gone.set()

    async def wait_for_sent(self, n: int) -> None:
        async with asyncio.timeout(2):
            while len(self.sent) < n:
                self._sent_event.clear()
                await self._sent_event.wait()


# ---------------------------------------------------------------- hub


def test_queue_size_must_be_positive() -> None:
    with pytest.raises(ValueError, match="queue_size"):
        EventHub(0)


async def test_every_subscriber_gets_every_frame_in_order() -> None:
    hub = EventHub(10)
    a, b = hub.subscribe(), hub.subscribe()
    for i in range(3):
        hub.publish(frame(i))
    for sub in (a, b):
        assert [sub.queue.get_nowait().id for _ in range(3)] == ["e0", "e1", "e2"]


async def test_full_queue_drops_only_that_subscriber_and_publish_never_blocks() -> None:
    hub = EventHub(3)
    slow, fast = hub.subscribe(), hub.subscribe()
    received = []
    for i in range(10):
        hub.publish(frame(i))  # sync: the test would hang here if it ever waited
        received.append(fast.queue.get_nowait())  # the fast client keeps its queue drained

    assert slow.dropped.is_set()
    assert not fast.dropped.is_set()
    assert hub.dropped_total == 1
    assert hub.subscriber_count == 1
    assert [f.id for f in received] == [f"e{i}" for i in range(10)]  # nothing lost for fast


async def test_dropped_subscriber_gets_nothing_more() -> None:
    hub = EventHub(1)
    slow = hub.subscribe()
    hub.publish(frame(0))
    hub.publish(frame(1))  # overflow: dropped
    hub.publish(frame(2))
    assert slow.queue.qsize() == 1
    assert hub.dropped_total == 1  # counted once, not once per later publish


async def test_unsubscribe_is_idempotent() -> None:
    hub = EventHub(2)
    sub = hub.subscribe()
    hub.unsubscribe(sub)
    hub.unsubscribe(sub)
    assert hub.subscriber_count == 0


# ---------------------------------------------------------------- handler


async def test_snapshot_is_sent_before_live_frames() -> None:
    hub = EventHub(10)
    sub = hub.subscribe()
    hub.publish(frame(9, "open", "live"))  # queued before the snapshot is even sent
    ws = FakeSocket()
    snapshot = [("a", "OPEN", "snap-a"), ("b", "CLOSED", "snap-b")]
    task = asyncio.create_task(serve_subscriber(ws, hub, sub, snapshot, CLOSE_TIMEOUT))
    await ws.wait_for_sent(3)
    ws.disconnect()

    assert await task is Outcome.DISCONNECTED
    assert ws.sent == ["snap-a", "snap-b", '{"n":9}']
    assert hub.subscriber_count == 0  # cleaned up


async def test_queued_frame_older_than_the_snapshot_is_not_replayed() -> None:
    # The event is already CLOSED in the snapshot; a stale queued "open" must not roll it back.
    hub = EventHub(10)
    sub = hub.subscribe()
    hub.publish(frame(1, "open", "x"))
    hub.publish(frame(2, "close", "x"))  # also covered: the snapshot is already CLOSED
    hub.publish(frame(3, "open", "y"))  # a different event: delivered
    ws = FakeSocket()
    task = asyncio.create_task(serve_subscriber(ws, hub, sub, [("x", "CLOSED", "snap-x")], 0.2))
    await ws.wait_for_sent(2)
    ws.disconnect()
    await task
    assert ws.sent == ["snap-x", '{"n":3}']


async def test_close_after_an_open_snapshot_is_delivered() -> None:
    hub = EventHub(10)
    sub = hub.subscribe()
    hub.publish(frame(1, "open", "x"))  # duplicate of what the snapshot shows
    hub.publish(frame(2, "close", "x"))  # genuinely new
    ws = FakeSocket()
    task = asyncio.create_task(serve_subscriber(ws, hub, sub, [("x", "OPEN", "snap-x")], 0.2))
    await ws.wait_for_sent(2)
    ws.disconnect()
    await task
    assert ws.sent == ["snap-x", '{"n":2}']


async def test_slow_client_is_closed_with_1013_and_others_are_unaffected() -> None:
    hub = EventHub(5)
    slow_ws, fast_ws = FakeSocket(stalled=True), FakeSocket()
    slow_sub, fast_sub = hub.subscribe(), hub.subscribe()
    slow = asyncio.create_task(serve_subscriber(slow_ws, hub, slow_sub, [], CLOSE_TIMEOUT))
    fast = asyncio.create_task(serve_subscriber(fast_ws, hub, fast_sub, [], CLOSE_TIMEOUT))

    for i in range(50):
        hub.publish(frame(i))
        await asyncio.sleep(0)  # let the fast client's sender run

    assert await asyncio.wait_for(slow, 2) is Outcome.DROPPED
    assert slow_ws.close_code == CLOSE_TRY_AGAIN_LATER
    assert slow_ws.sent == []  # it never got anything through, and nothing else waited for it
    await fast_ws.wait_for_sent(50)
    assert fast_ws.close_code is None  # still connected
    assert [s for s in fast_ws.sent] == [f'{{"n":{i}}}' for i in range(50)]

    fast_ws.disconnect()
    assert await fast is Outcome.DISCONNECTED
    assert hub.dropped_total == 1
    assert hub.subscriber_count == 0


async def test_a_close_frame_that_cannot_be_sent_does_not_hang_the_handler() -> None:
    hub = EventHub(1)
    ws = FakeSocket(stalled=True, close_hangs=True)
    sub = hub.subscribe()
    task = asyncio.create_task(serve_subscriber(ws, hub, sub, [], CLOSE_TIMEOUT))
    for i in range(3):
        hub.publish(frame(i))
    assert await asyncio.wait_for(task, 2) is Outcome.DROPPED
    assert ws.close_code is None  # the close never completed; the handler gave up on it


async def test_client_disconnect_ends_the_handler_and_unsubscribes() -> None:
    hub = EventHub(5)
    ws = FakeSocket()
    sub = hub.subscribe()
    task = asyncio.create_task(serve_subscriber(ws, hub, sub, [], CLOSE_TIMEOUT))
    await asyncio.sleep(0)
    assert hub.subscriber_count == 1
    ws.disconnect()
    assert await asyncio.wait_for(task, 2) is Outcome.DISCONNECTED
    assert hub.subscriber_count == 0
    assert ws.close_code is None  # nothing to close: the client already left
