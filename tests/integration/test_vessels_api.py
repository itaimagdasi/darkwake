"""Slice 3.5: GET /vessels and GET /events/{id} against real PostGIS."""

import uuid
from collections.abc import AsyncIterator
from datetime import UTC, datetime, timedelta

import pytest
from httpx import ASGITransport, AsyncClient
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncEngine

from darkwake.api.app import create_app
from darkwake.config import Settings
from darkwake.db.events import write_events
from darkwake.detectors.spatial_index import RENDEZVOUS_RES
from darkwake.domain.events import AnomalyEvent, AnomalyStatus, AnomalyType, point_wkt

pytestmark = pytest.mark.integration

T0 = datetime(2026, 1, 1, tzinfo=UTC)
BBOX = "9,55,13,58"


async def put(
    engine: AsyncEngine, mmsi: int, minutes: float, lon: float, lat: float, kind: str = "SAMPLED"
) -> None:
    async with engine.begin() as conn:
        await conn.execute(
            text(
                """
                INSERT INTO positions (mmsi, ts, geom, sog_kn, cog_deg, nav_status, kind)
                VALUES (:mmsi, :ts, ST_SetSRID(ST_MakePoint(:lon, :lat), 4326)::geography,
                        8.5, 90, 0, CAST(:kind AS position_kind))
                """
            ),
            {"mmsi": mmsi, "ts": T0 + timedelta(minutes=minutes), "lon": lon, "lat": lat,
             "kind": kind},
        )  # fmt: skip


@pytest.fixture
async def client(engine: AsyncEngine) -> AsyncIterator[AsyncClient]:
    app = create_app(Settings(vessels_window_s=600, vessels_max=2), engine, {})
    async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as c:
        yield c


async def test_empty_table_has_no_clock_and_no_vessels(client: AsyncClient) -> None:
    body = (await client.get("/vessels", params={"bbox": BBOX})).json()
    assert body == {"as_of": None, "vessels": [], "truncated": False}


async def test_latest_fix_per_vessel_inside_the_box_and_window(
    engine: AsyncEngine, client: AsyncClient
) -> None:
    await put(engine, 219_000_001, 0, 10.0, 56.0)
    await put(engine, 219_000_001, 15, 10.1, 56.1)  # newer fix wins
    await put(engine, 219_000_002, 20, 11.0, 56.0)  # the newest anywhere: as_of
    await put(engine, 219_000_003, 1, 10.0, 56.0)  # 19 min behind as_of: outside the 10 min window
    await put(engine, 219_000_004, 19, 20.0, 56.0)  # outside the box
    await put(engine, 219_000_005, 19.5, 10.0, 56.0, kind="GLITCH")  # rejected outlier

    body = (await client.get("/vessels", params={"bbox": BBOX})).json()

    assert body["as_of"] == "2026-01-01T00:20:00Z"
    assert not body["truncated"]
    by_mmsi = {v["mmsi"]: v for v in body["vessels"]}
    assert set(by_mmsi) == {219_000_001, 219_000_002}
    assert (by_mmsi[219_000_001]["lon"], by_mmsi[219_000_001]["lat"]) == (10.1, 56.1)
    assert by_mmsi[219_000_001]["sog_kn"] == 8.5


async def test_response_is_capped_and_says_so(engine: AsyncEngine, client: AsyncClient) -> None:
    for i in range(3):
        await put(engine, 219_000_010 + i, 1, 10.0, 56.0)
    body = (await client.get("/vessels", params={"bbox": BBOX})).json()
    assert len(body["vessels"]) == 2
    assert body["truncated"]


async def test_bad_bbox_is_rejected(client: AsyncClient) -> None:
    assert (await client.get("/vessels", params={"bbox": "1,2,3"})).status_code == 422
    assert (await client.get("/vessels")).status_code == 422


def rendezvous() -> AnomalyEvent:
    return AnomalyEvent(
        type=AnomalyType.RENDEZVOUS,
        status=AnomalyStatus.OPEN,
        mmsi=219_000_001,
        other_mmsi=219_000_002,
        start_ts_ms=int(T0.timestamp() * 1000),
        score=0.7,
        geom_wkt=point_wkt(10.6, 57.7),
        lat=57.7,
        lon=10.6,
        detector_version="t",
        details={"d_km": 0.5},
    )


async def test_rendezvous_detail_carries_its_h3_cell(
    engine: AsyncEngine, client: AsyncClient
) -> None:
    event = rendezvous()
    async with engine.begin() as conn:
        await write_events(conn, [event])

    body = (await client.get(f"/events/{event.id}")).json()

    assert body["id"] == str(event.id)
    assert body["geometry"] == {"type": "Point", "coordinates": [10.6, 57.7]}
    assert body["details"] == {"d_km": 0.5}
    ring = body["hex"]["coordinates"][0]
    assert body["hex"]["type"] == "Polygon"
    assert len(ring) == 7  # a closed hexagon: six corners, the first repeated
    assert ring[0] == ring[-1]
    lons, lats = [p[0] for p in ring], [p[1] for p in ring]
    # Contains the event point; a res-7 cell is a few hundredths of a degree across.
    assert min(lons) < 10.6 < max(lons)
    assert min(lats) < 57.7 < max(lats)
    assert 0.01 < max(lats) - min(lats) < 0.05
    assert RENDEZVOUS_RES == 7


async def test_non_rendezvous_has_no_hex_and_unknown_id_is_404(
    engine: AsyncEngine, client: AsyncClient
) -> None:
    gap = AnomalyEvent(
        type=AnomalyType.DARK_GAP,
        status=AnomalyStatus.OPEN,
        mmsi=219_000_001,
        start_ts_ms=int(T0.timestamp() * 1000),
        score=0.5,
        geom_wkt=point_wkt(10.0, 57.0),
        lat=57.0,
        lon=10.0,
        detector_version="t",
    )
    async with engine.begin() as conn:
        await write_events(conn, [gap])
    assert (await client.get(f"/events/{gap.id}")).json()["hex"] is None
    assert (await client.get(f"/events/{uuid.uuid4()}")).status_code == 404
    assert (await client.get("/events/not-a-uuid")).status_code == 422
