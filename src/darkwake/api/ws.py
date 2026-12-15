"""``/ws/events``: snapshot from the database, then live frames from the hub (DESIGN §7.1)."""

import asyncio
import contextlib
from collections.abc import Sequence
from enum import StrEnum
from typing import Protocol

from fastapi import APIRouter, WebSocket, WebSocketDisconnect
from sqlalchemy.ext.asyncio import AsyncEngine

from darkwake.api.hub import EventHub, Frame, Subscription
from darkwake.api.schemas import event_message_from_row
from darkwake.db.event_queries import EventFilter, fetch_events
from darkwake.observability.logging import get_logger
from darkwake.observability.metrics import WS_CLIENTS, WS_DROPPED

log = get_logger(__name__)

router = APIRouter(tags=["events"])

CLOSE_TRY_AGAIN_LATER = 1013  # RFC 6455 registry: "service overloaded, try again later"
CLOSE_INTERNAL_ERROR = 1011


class Socket(Protocol):
    """The part of a WebSocket the handler uses, so tests can substitute a fake."""

    async def send_text(self, data: str) -> None: ...
    async def receive_text(self) -> str: ...
    async def close(self, code: int = 1000) -> None: ...


class Outcome(StrEnum):
    DISCONNECTED = "disconnected"  # the client left (or the socket broke)
    DROPPED = "dropped"  # too slow: closed with 1013


def _covered_by_snapshot(snapshot: dict[str, str], frame: Frame) -> bool:
    """True when the snapshot already shows this transition or a later one.

    A frame can be queued from before the snapshot was read. Sending an ``open`` after a
    snapshot row that is already CLOSED would roll the client's view of the event backwards.
    """
    status = snapshot.get(frame.id)
    return status is not None and (status == "CLOSED" or frame.op == "open")


async def _pump(ws: Socket, sub: Subscription, snapshot: Sequence[tuple[str, str, str]]) -> None:
    """Snapshot first, then everything the hub queues for this client."""
    covered = {event_id: status for event_id, status, _ in snapshot}
    for _, _, payload in snapshot:
        await ws.send_text(payload)
    while True:
        frame = await sub.queue.get()
        if not _covered_by_snapshot(covered, frame):
            await ws.send_text(frame.payload)


async def _watch_client(ws: Socket) -> None:
    """Read and ignore whatever the client sends; ends when it disconnects. Without a reader
    nobody would notice a client closing while the queue is idle."""
    while True:
        await ws.receive_text()


async def serve_subscriber(
    ws: Socket,
    hub: EventHub,
    sub: Subscription,
    snapshot: Sequence[tuple[str, str, str]],
    close_timeout_s: float,
) -> Outcome:
    """Run one client until it leaves or the hub drops it.

    Three tasks race: the sender, the reader, and the "was I dropped?" flag. The flag is its
    own task because a slow client's sender is *stuck inside* ``send_text`` (TCP buffer
    full), so it cannot look at anything. Whoever finishes first ends the connection.
    """
    tasks = {
        asyncio.create_task(_pump(ws, sub, snapshot)),
        asyncio.create_task(_watch_client(ws)),
        asyncio.create_task(sub.dropped.wait()),
    }
    try:
        await asyncio.wait(tasks, return_when=asyncio.FIRST_COMPLETED)
    finally:
        for task in tasks:
            task.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)
        hub.unsubscribe(sub)

    if not sub.dropped.is_set():
        return Outcome.DISCONNECTED
    # The close frame itself queues behind the data the slow client is not reading, so it may
    # never go out: bound it, then let the framework tear the connection down.
    with contextlib.suppress(Exception):
        await asyncio.wait_for(ws.close(CLOSE_TRY_AGAIN_LATER), close_timeout_s)
    return Outcome.DROPPED


@router.websocket("/ws/events")
async def events_socket(websocket: WebSocket) -> None:
    state = websocket.app.state
    hub: EventHub = state.hub
    engine: AsyncEngine = state.engine
    await websocket.accept()

    # Subscribe BEFORE reading the snapshot: anything published during the read is queued,
    # not lost. The price is that the two may overlap, which _covered_by_snapshot handles.
    sub = hub.subscribe()
    try:
        async with engine.connect() as conn:
            rows = await fetch_events(conn, EventFilter(), state.settings.ws_snapshot_size)
    except Exception:
        hub.unsubscribe(sub)
        log.exception("ws_snapshot_failed")
        await websocket.close(CLOSE_INTERNAL_ERROR)
        return

    # Oldest first, so a client that appends renders them in time order.
    snapshot = [
        (str(m.id), m.status.value, m.model_dump_json())
        for m in map(event_message_from_row, reversed(rows))
    ]
    log.info("ws_connected", clients=hub.subscriber_count, snapshot=len(snapshot))
    WS_CLIENTS.inc()
    try:
        outcome = await serve_subscriber(
            websocket, hub, sub, snapshot, state.settings.ws_close_timeout_s
        )
    except WebSocketDisconnect:
        outcome = Outcome.DISCONNECTED
    finally:
        WS_CLIENTS.dec()
    if outcome is Outcome.DROPPED:
        WS_DROPPED.inc()
    log.info("ws_closed", outcome=outcome.value, clients=hub.subscriber_count)
