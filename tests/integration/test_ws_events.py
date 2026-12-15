"""Slice 3.4 "done when": a slow client is disconnected, the others are unaffected.

Real everything: uvicorn on a loopback port, real TCP sockets, real Redis stream, real
PostGIS snapshot. The fake-socket tests in tests/unit prove the logic; these prove it also
holds when "slow" means a genuinely full kernel send buffer.
"""

import asyncio
import json
import socket
from collections.abc import AsyncIterator, Callable
from contextlib import asynccontextmanager
from dataclasses import dataclass

import pytest
import redis.asyncio as aioredis
import uvicorn
from fastapi import FastAPI
from sqlalchemy.ext.asyncio import AsyncEngine
from websockets.asyncio.client import ClientConnection, connect

from darkwake.api.app import create_app
from darkwake.api.feed import EventFeed
from darkwake.api.hub import EventHub, Frame
from darkwake.config import Settings
from darkwake.db.events import write_events
from darkwake.domain.events import AnomalyEvent, AnomalyStatus, AnomalyType, point_wkt
from darkwake.stream.events import EventPublisher

pytestmark = pytest.mark.integration

T = 1_767_225_600_000
MIN = 60_000
BIG = "x" * 262_144  # a 256 KiB frame: a handful fill any socket buffer


def gap(i: int, start: int, status: AnomalyStatus = AnomalyStatus.OPEN) -> AnomalyEvent:
    return AnomalyEvent(
        type=AnomalyType.DARK_GAP,
        status=status,
        mmsi=219_000_000 + i,
        start_ts_ms=start,
        end_ts_ms=None if status is AnomalyStatus.OPEN else start + MIN,
        score=0.5,
        geom_wkt=point_wkt(10.0, 57.0),
        lat=57.0,
        lon=10.0,
        detector_version="t",
    )


@dataclass
class Server:
    port: int
    app: FastAPI
    hub: EventHub
    feed: EventFeed

    @property
    def url(self) -> str:
        return f"ws://127.0.0.1:{self.port}/ws/events"


@asynccontextmanager
async def running(
    engine: AsyncEngine,
    redis_client: aioredis.Redis,
    ws_queue_size: int = 100,
    ws_snapshot_size: int = 50,
) -> AsyncIterator[Server]:
    config = Settings(ws_queue_size=ws_queue_size, ws_snapshot_size=ws_snapshot_size)
    hub = EventHub(config.ws_queue_size)
    app = create_app(config, engine, {}, hub=hub)
    feed = EventFeed(redis_client, hub)
    feed_task = asyncio.create_task(feed.run(block_ms=100))
    server = uvicorn.Server(
        uvicorn.Config(
            app,
            host="127.0.0.1",
            port=0,
            log_config=None,
            ws_max_size=2**22,
            timeout_graceful_shutdown=2,
        )
    )
    serve_task = asyncio.create_task(server.serve())
    try:
        async with asyncio.timeout(10):
            while not server.started:  # noqa: ASYNC110 - uvicorn exposes a flag only
                await asyncio.sleep(0.01)
            await feed.ready.wait()
        port = server.servers[0].sockets[0].getsockname()[1]
        yield Server(port, app, hub, feed)
    finally:
        server.should_exit = True
        feed_task.cancel()
        await asyncio.gather(serve_task, feed_task, return_exceptions=True)


async def next_json(ws: ClientConnection, wait_s: float = 5) -> dict[str, object]:
    async with asyncio.timeout(wait_s):
        message = await ws.recv()
    assert isinstance(message, str)
    result: dict[str, object] = json.loads(message)
    return result


async def wait_until(predicate: Callable[[], bool], wait_s: float = 10) -> None:
    """Poll a plain-state condition (a counter on the hub): there is no event to await."""
    async with asyncio.timeout(wait_s):
        while not predicate():  # noqa: ASYNC110
            await asyncio.sleep(0.02)


async def test_snapshot_then_live_events_from_redis(
    engine: AsyncEngine, redis_async: aioredis.Redis
) -> None:
    async with engine.begin() as conn:
        await write_events(conn, [gap(1, T), gap(2, T + MIN)])
    publisher = EventPublisher(redis_async)
    async with running(engine, redis_async) as server, connect(server.url) as ws:
        # On connect: what the database already has, oldest first, marked as a snapshot.
        first, second = await next_json(ws), await next_json(ws)
        assert (first["op"], first["mmsi"]) == ("snapshot", 219_000_001)
        assert (second["op"], second["mmsi"]) == ("snapshot", 219_000_002)

        # Then live: a tracker publishes an event, the feed fans it out.
        live = gap(3, T + 2 * MIN)
        await publisher.publish([live])
        message = await next_json(ws)
        assert message["op"] == "open"
        assert message["id"] == str(live.id)
        assert message["start_ts"] == "2026-01-01T00:02:00Z"

        # Published twice (at-least-once after a tracker crash): the client sees it once.
        await publisher.publish([live, live])
        closing = gap(3, T + 2 * MIN, AnomalyStatus.CLOSED)
        await publisher.publish([closing])
        message = await next_json(ws)
        assert (message["op"], message["status"]) == ("close", "CLOSED")


async def test_snapshot_is_capped_to_the_latest_events(
    engine: AsyncEngine, redis_async: aioredis.Redis
) -> None:
    async with engine.begin() as conn:
        await write_events(conn, [gap(i, T + i * MIN) for i in range(10)])
    async with (
        running(engine, redis_async, ws_snapshot_size=3) as server,
        connect(server.url) as ws,
    ):
        got = [await next_json(ws) for _ in range(3)]
        assert [m["mmsi"] for m in got] == [219_000_007, 219_000_008, 219_000_009]
        with pytest.raises(TimeoutError):
            await next_json(ws, wait_s=0.3)  # nothing beyond those 3


async def test_many_clients_all_receive_the_same_stream(
    engine: AsyncEngine, redis_async: aioredis.Redis
) -> None:
    async with running(engine, redis_async) as server:
        async with connect(server.url) as a, connect(server.url) as b:
            await wait_until(lambda: server.hub.subscriber_count == 2)
            await EventPublisher(redis_async).publish([gap(i, T + i * MIN) for i in range(5)])
            for ws in (a, b):
                assert [(await next_json(ws))["mmsi"] for _ in range(5)] == [
                    219_000_000 + i for i in range(5)
                ]
        await wait_until(lambda: server.hub.subscriber_count == 0)  # both left: cleaned up


async def test_a_client_that_stops_reading_is_dropped_and_the_others_are_unaffected(
    engine: AsyncEngine, redis_async: aioredis.Redis
) -> None:
    frames = 120  # 120 x 256 KiB = 30 MiB: far more than any socket buffer plus the queue
    async with running(engine, redis_async, ws_queue_size=5) as server:
        # A raw TCP client: completes the WebSocket handshake, then never reads another byte.
        # Small receive buffer so the kernel's backlog fills quickly.
        raw = socket.socket()
        raw.setsockopt(socket.SOL_SOCKET, socket.SO_RCVBUF, 4096)
        raw.setblocking(False)
        loop = asyncio.get_running_loop()
        await loop.sock_connect(raw, ("127.0.0.1", server.port))
        reader, writer = await asyncio.open_connection(sock=raw, limit=4096)
        writer.write(
            b"GET /ws/events HTTP/1.1\r\nHost: x\r\nUpgrade: websocket\r\n"
            b"Connection: Upgrade\r\nSec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\n"
            b"Sec-WebSocket-Version: 13\r\n\r\n"
        )
        await reader.readuntil(b"\r\n\r\n")  # 101 Switching Protocols; now go silent

        async with connect(server.url, max_size=2**22) as healthy:
            await wait_until(lambda: server.hub.subscriber_count == 2)
            received = 0

            async def read_all() -> None:
                nonlocal received
                while received < frames:
                    await healthy.recv()
                    received += 1

            reading = asyncio.create_task(read_all())
            for i in range(frames):
                server.hub.publish(Frame(id=f"e{i}", op="open", payload=f'{{"pad":"{BIG}"}}'))
                # Pace the publisher so the healthy client is never more than 2 frames behind
                # (server, client and publisher share one event loop here, so a free-running
                # publisher would outrun even a healthy reader and the test would be about
                # CPU scheduling). The silent client gets the same frames and reads none.
                await wait_until(lambda: received >= i - 1)  # noqa: B023 - runs before the next i

            await wait_until(lambda: server.hub.dropped_total == 1)
            async with asyncio.timeout(20):
                await reading
            assert received == frames  # the healthy client lost nothing, and was never stalled
            assert server.hub.subscriber_count == 1  # only the healthy one remains

        # The silent client finally reads. What was already in flight arrives, then EOF: the
        # server tore the connection down. (Not a clean 1013: the sender was cancelled in the
        # middle of a frame, so no valid close frame can follow. A client that reads slowly
        # but steadily, rather than not at all, does get the 1013; see the unit tests.)
        async with asyncio.timeout(15):
            while await reader.read(1 << 20):
                pass
        writer.close()
        await wait_until(lambda: server.hub.subscriber_count == 0)
