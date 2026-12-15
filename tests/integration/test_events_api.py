"""Slice 3.4: GET /events against real PostGIS (keyset pagination, filters)."""

import uuid
from collections.abc import AsyncIterator
from dataclasses import replace
from datetime import UTC, datetime
from typing import Any

import pytest
from httpx import ASGITransport, AsyncClient
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncEngine

from darkwake.api.app import create_app
from darkwake.config import Settings
from darkwake.db.events import write_events
from darkwake.domain.events import (
    AnomalyEvent,
    AnomalyStatus,
    AnomalyType,
    line_wkt,
    point_wkt,
)

pytestmark = pytest.mark.integration

T = 1_767_225_600_000  # 2026-01-01T00:00:00Z
MIN = 60_000


def gap(i: int, start: int, lon: float = 10.0, lat: float = 57.0) -> AnomalyEvent:
    return AnomalyEvent(
        type=AnomalyType.DARK_GAP,
        status=AnomalyStatus.OPEN,
        mmsi=219_000_000 + i,
        start_ts_ms=start,
        score=0.5,
        geom_wkt=point_wkt(lon, lat),
        lat=lat,
        lon=lon,
        detector_version="t",
    )


def teleport(i: int, start: int) -> AnomalyEvent:
    return AnomalyEvent(
        type=AnomalyType.TELEPORT,
        status=AnomalyStatus.CLOSED,
        mmsi=219_000_000 + i,
        start_ts_ms=start,
        end_ts_ms=start,
        score=0.9,
        geom_wkt=line_wkt(11.0, 56.0, 11.5, 56.5),
        lat=56.5,
        lon=11.5,
        detector_version="t",
    )


def rendezvous(i: int, start: int) -> AnomalyEvent:
    return AnomalyEvent(
        type=AnomalyType.RENDEZVOUS,
        status=AnomalyStatus.OPEN,
        mmsi=219_000_000 + i,
        other_mmsi=219_000_500 + i,
        start_ts_ms=start,
        score=0.8,
        geom_wkt=point_wkt(10.6, 57.7),
        lat=57.7,
        lon=10.6,
        detector_version="t",
    )


async def seed(engine: AsyncEngine, events: list[AnomalyEvent]) -> None:
    async with engine.begin() as conn:
        await write_events(conn, events)


@pytest.fixture
async def client(engine: AsyncEngine) -> AsyncIterator[AsyncClient]:
    app = create_app(Settings(), engine, {})
    async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as c:
        yield c


async def get_all_pages(client: AsyncClient, **params: Any) -> list[list[str]]:
    """Follow next_cursor to the end; returns the ids of each page."""
    pages: list[list[str]] = []
    cursor: str | None = None
    while True:
        query = dict(params) | ({"cursor": cursor} if cursor else {})
        body = (await client.get("/events", params=query)).json()
        pages.append([item["id"] for item in body["items"]])
        cursor = body["next_cursor"]
        if cursor is None:
            return pages
        assert len(pages) < 100, "cursor never ends"


async def test_empty_table_is_an_empty_page(client: AsyncClient) -> None:
    body = (await client.get("/events")).json()
    assert body == {"items": [], "next_cursor": None}


async def test_events_come_newest_first_with_the_documented_shape(
    engine: AsyncEngine, client: AsyncClient
) -> None:
    await seed(engine, [gap(1, T), rendezvous(2, T + MIN), teleport(3, T + 2 * MIN)])

    items = (await client.get("/events")).json()["items"]

    assert [i["type"] for i in items] == ["TELEPORT", "RENDEZVOUS", "DARK_GAP"]
    first = items[0]
    assert set(first) == {
        "id", "type", "status", "mmsi", "other_mmsi", "start_ts", "end_ts", "score", "lat", "lon",
    }  # fmt: skip
    assert first["start_ts"] == "2026-01-01T00:02:00Z"
    assert first["end_ts"] == "2026-01-01T00:02:00Z"
    assert items[1]["other_mmsi"] == 219_000_502
    assert items[2]["end_ts"] is None


async def test_representative_point_is_the_end_of_a_line(
    engine: AsyncEngine, client: AsyncClient
) -> None:
    # The live notice says lat/lon = (56.5, 11.5), the end of the teleport's line; a snapshot
    # row must say the same or the marker jumps when it is replaced by the live update.
    await seed(engine, [teleport(1, T), gap(2, T + MIN, lon=10.25, lat=57.75)])
    teleport_row, gap_row = (
        await client.get("/events", params={"from": "2026-01-01T00:00:00Z"})
    ).json()["items"][::-1]
    assert (teleport_row["lat"], teleport_row["lon"]) == (56.5, 11.5)
    assert (gap_row["lat"], gap_row["lon"]) == (57.75, 10.25)


async def test_a_closed_gap_is_reported_closed_with_its_end(
    engine: AsyncEngine, client: AsyncClient
) -> None:
    opened = gap(1, T)
    closed = replace(
        opened,
        status=AnomalyStatus.CLOSED,
        end_ts_ms=T + 45 * MIN,
        geom_wkt=line_wkt(10.0, 57.0, 10.5, 57.4),
        lat=57.4,
        lon=10.5,
    )
    await seed(engine, [opened, closed])

    [item] = (await client.get("/events")).json()["items"]

    assert item["status"] == "CLOSED"
    assert item["end_ts"] == "2026-01-01T00:45:00Z"
    assert (item["lat"], item["lon"]) == (57.4, 10.5)


async def test_pagination_visits_every_row_once_even_when_start_ts_ties(
    engine: AsyncEngine, client: AsyncClient
) -> None:
    # 30 events in 6 groups of 5 sharing a start_ts: page boundaries fall inside ties.
    events = [gap(i, T + (i // 5) * MIN) for i in range(30)]
    await seed(engine, events)

    pages = await get_all_pages(client, limit=7)

    assert [len(p) for p in pages] == [7, 7, 7, 7, 2]
    flat = [i for page in pages for i in page]
    assert len(flat) == len(set(flat)) == 30
    assert set(flat) == {str(e.id) for e in events}
    # And the order is the documented one: start_ts desc, then id desc.
    everything = (await client.get("/events", params={"limit": 200})).json()["items"]
    assert flat == [i["id"] for i in everything]
    keys = [(i["start_ts"], i["id"]) for i in everything]
    assert keys == sorted(keys, reverse=True)


async def test_exact_multiple_of_page_size_ends_without_an_empty_page(
    engine: AsyncEngine, client: AsyncClient
) -> None:
    await seed(engine, [gap(i, T + i * MIN) for i in range(6)])
    pages = await get_all_pages(client, limit=3)
    assert [len(p) for p in pages] == [3, 3]  # no trailing empty page


async def test_new_events_do_not_shift_pages_already_being_read(
    engine: AsyncEngine, client: AsyncClient
) -> None:
    # The reason it is keyset and not OFFSET: with OFFSET, an insert at the head would push
    # a row from page 1 onto page 2 and the client would see it twice.
    await seed(engine, [gap(i, T + i * MIN) for i in range(10)])
    first = (await client.get("/events", params={"limit": 4})).json()
    await seed(engine, [gap(99, T + 500 * MIN)])  # newer than everything
    second = (
        await client.get("/events", params={"limit": 4, "cursor": first["next_cursor"]})
    ).json()

    ids_first = {i["id"] for i in first["items"]}
    ids_second = {i["id"] for i in second["items"]}
    assert not ids_first & ids_second
    assert len(second["items"]) == 4


async def test_filters(engine: AsyncEngine, client: AsyncClient) -> None:
    closed_gap = replace(gap(4, T + 3 * MIN), status=AnomalyStatus.CLOSED, end_ts_ms=T + 9 * MIN)
    await seed(
        engine,
        [
            gap(1, T, lon=10.0, lat=57.0),
            teleport(2, T + MIN),
            rendezvous(3, T + 2 * MIN),
            gap(4, T + 3 * MIN),
            closed_gap,
            gap(5, T + 4 * MIN, lon=2.0, lat=50.0),  # far outside the Danish straits
        ],
    )

    async def ids(**params: str) -> set[int]:
        return {i["mmsi"] for i in (await client.get("/events", params=params)).json()["items"]}

    assert await ids(type="TELEPORT") == {219_000_002}
    assert await ids(type="DARK_GAP") == {219_000_001, 219_000_004, 219_000_005}
    assert await ids(status="CLOSED") == {219_000_002, 219_000_004}
    assert await ids(type="DARK_GAP", status="OPEN") == {219_000_001, 219_000_005}
    assert await ids(bbox="9,56,13,59") == {219_000_001, 219_000_002, 219_000_003, 219_000_004}
    # [from, to): the event at exactly `to` is out, the one at exactly `from` is in.
    window = await ids(**{"from": "2026-01-01T00:01:00Z", "to": "2026-01-01T00:03:00Z"})
    assert window == {219_000_002, 219_000_003}


async def test_filters_apply_on_every_page(engine: AsyncEngine, client: AsyncClient) -> None:
    await seed(
        engine,
        [gap(i, T + i * MIN) for i in range(6)] + [teleport(10 + i, T + i * MIN) for i in range(6)],
    )
    pages = await get_all_pages(client, type="TELEPORT", limit=4)
    assert [len(p) for p in pages] == [4, 2]


async def test_limit_is_capped(engine: AsyncEngine) -> None:
    app = create_app(Settings(events_max_limit=5), engine, {})
    await seed(engine, [gap(i, T + i * MIN) for i in range(8)])
    async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as c:
        body = (await c.get("/events", params={"limit": 1000})).json()
    assert len(body["items"]) == 5
    assert body["next_cursor"] is not None


async def test_keyset_predicate_is_served_by_the_index(engine: AsyncEngine) -> None:
    # Seq scans are legitimately cheaper on a tiny table, so forbid them to see whether the
    # index *can* answer the query: that is what keeps page N as fast as page 1 at scale.
    await seed(engine, [gap(i, T + i * MIN) for i in range(50)])
    async with engine.connect() as conn:
        await conn.execute(text("SET enable_seqscan = off"))
        plan = "\n".join(
            row[0]
            for row in await conn.execute(
                text(
                    "EXPLAIN SELECT id FROM anomaly_events "
                    "WHERE (start_ts, id) < (:ts, :id) "
                    "ORDER BY start_ts DESC, id DESC LIMIT 10"
                ),
                {"ts": datetime(2026, 1, 1, 0, 30, tzinfo=UTC), "id": uuid.UUID(int=0)},
            )
        )
    assert "anomaly_events_start_id" in plan
    assert "Sort" not in plan  # the index already delivers the order
