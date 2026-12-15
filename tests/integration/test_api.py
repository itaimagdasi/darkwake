"""Slice 1.4: the API against real PostGIS and Redis."""

import json
from collections.abc import AsyncIterator, Sequence
from datetime import UTC, datetime
from pathlib import Path

import pytest
import redis.asyncio as aioredis
from httpx import ASGITransport, AsyncClient
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncEngine

from darkwake.api.app import create_app
from darkwake.api.readiness import (
    database_check,
    migrations_check,
    migrations_head,
    redis_check,
)
from darkwake.config import Settings
from darkwake.db.positions import insert_positions
from darkwake.domain.models import PositionKind, PositionReport, StoredFix
from darkwake.observability.logging import configure_logging
from darkwake.stream.sharding import shard_for

pytestmark = pytest.mark.integration

ROOT = Path(__file__).resolve().parents[2]
MMSI = 219000123
T0 = int(datetime(2026, 1, 1, tzinfo=UTC).timestamp() * 1000)


def fix(mmsi: int, i: int, lon: float, lat: float) -> PositionReport:
    return PositionReport(mmsi=mmsi, ts_ms=T0 + i * 10_000, lat=lat, lon=lon, source="test")


async def seed(
    engine: AsyncEngine,
    reports: Sequence[PositionReport],
    kind: PositionKind = PositionKind.SAMPLED,
) -> None:
    async with engine.begin() as conn:
        await insert_positions(conn, [StoredFix(r, kind) for r in reports])


@pytest.fixture
async def client(
    engine: AsyncEngine, redis_async: aioredis.Redis, capsys: pytest.CaptureFixture[str]
) -> AsyncIterator[AsyncClient]:
    configure_logging("INFO", "json")
    settings = Settings(shard_count=8, track_simplify_over=50)
    checks = {
        "database": database_check(engine),
        "redis": redis_check(redis_async),
        "migrations": migrations_check(engine, migrations_head(ROOT / "alembic.ini")),
    }
    app = create_app(settings, engine, checks)
    async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as c:
        yield c


async def test_ready_against_real_services(client: AsyncClient) -> None:
    response = await client.get("/health/ready")
    assert response.status_code == 200
    assert response.json()["checks"] == {"database": "ok", "redis": "ok", "migrations": "ok"}


async def test_ready_fails_when_database_is_behind_head(
    engine: AsyncEngine, redis_async: aioredis.Redis
) -> None:
    app = create_app(
        Settings(),
        engine,
        {"migrations": migrations_check(engine, "9999_not_a_revision")},
    )
    async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as c:
        response = await c.get("/health/ready")
    assert response.status_code == 503
    assert response.json()["checks"] == {"migrations": "failed"}


async def test_ready_fails_when_postgres_is_unreachable() -> None:
    from sqlalchemy.ext.asyncio import create_async_engine

    dead = create_async_engine("postgresql+asyncpg://u:p@127.0.0.1:1/none")
    app = create_app(Settings(readiness_timeout_s=3), dead, {"database": database_check(dead)})
    async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as c:
        live = await c.get("/health/live")
        ready = await c.get("/health/ready")
    await dead.dispose()
    assert live.status_code == 200  # liveness never depends on the database
    assert ready.status_code == 503
    assert ready.json()["checks"] == {"database": "failed"}


async def test_track_is_geojson_in_time_order(engine: AsyncEngine, client: AsyncClient) -> None:
    # Inserted out of order; the line must still follow time. GeoJSON order is [lon, lat].
    await seed(
        engine,
        [fix(MMSI, 2, 10.2, 57.2), fix(MMSI, 0, 10.0, 57.0), fix(MMSI, 1, 10.1, 57.1)],
    )

    response = await client.get(f"/vessels/{MMSI}/track")

    assert response.status_code == 200
    body = response.json()
    assert body["type"] == "Feature"
    assert body["geometry"]["type"] == "LineString"
    assert body["geometry"]["coordinates"] == [[10.0, 57.0], [10.1, 57.1], [10.2, 57.2]]
    props = body["properties"]
    assert props["mmsi"] == MMSI
    assert props["points"] == 3
    assert props["simplified"] is False
    assert props["first_ts"] == "2026-01-01T00:00:00Z"
    assert props["last_ts"] == "2026-01-01T00:00:20Z"


async def test_track_window_is_half_open_and_per_vessel(
    engine: AsyncEngine, client: AsyncClient
) -> None:
    await seed(
        engine,
        [fix(MMSI, i, 10.0 + i / 100, 57.0) for i in range(5)] + [fix(MMSI + 1, 2, 11.0, 58.0)],
    )

    response = await client.get(
        f"/vessels/{MMSI}/track",
        params={"from": "2026-01-01T00:00:10Z", "to": "2026-01-01T00:00:30Z"},
    )

    coords = response.json()["geometry"]["coordinates"]
    assert coords == [[10.01, 57.0], [10.02, 57.0]]  # fixes at 10 s and 20 s, not 30 s


async def test_window_accepts_non_utc_offsets(engine: AsyncEngine, client: AsyncClient) -> None:
    await seed(engine, [fix(MMSI, 0, 10.0, 57.0), fix(MMSI, 1, 10.1, 57.1)])
    # 02:00:10+02:00 is 00:00:10Z: only the second fix is inside.
    response = await client.get(
        f"/vessels/{MMSI}/track", params={"from": "2026-01-01T02:00:10+02:00"}
    )
    assert response.json()["properties"]["points"] == 1


async def test_glitch_rows_are_evidence_not_track(engine: AsyncEngine, client: AsyncClient) -> None:
    await seed(engine, [fix(MMSI, 0, 10.0, 57.0), fix(MMSI, 2, 10.2, 57.0)])
    await seed(engine, [fix(MMSI, 1, 30.0, 57.0)], PositionKind.GLITCH)  # 30 km off, rejected
    body = (await client.get(f"/vessels/{MMSI}/track")).json()
    assert body["properties"]["points"] == 2
    assert body["geometry"]["coordinates"] == [[10.0, 57.0], [10.2, 57.0]]


async def test_single_fix_is_a_point_not_a_broken_line(
    engine: AsyncEngine, client: AsyncClient
) -> None:
    await seed(engine, [fix(MMSI, 0, 10.0, 57.0)])
    body = (await client.get(f"/vessels/{MMSI}/track")).json()
    assert body["geometry"] == {"type": "Point", "coordinates": [10.0, 57.0]}


async def test_unknown_vessel_and_empty_window_are_404(
    engine: AsyncEngine, client: AsyncClient
) -> None:
    await seed(engine, [fix(MMSI, 0, 10.0, 57.0)])
    assert (await client.get("/vessels/219999999/track")).status_code == 404
    empty = await client.get(f"/vessels/{MMSI}/track", params={"from": "2027-01-01T00:00:00Z"})
    assert empty.status_code == 404


async def test_long_track_is_simplified_and_keeps_its_ends(
    engine: AsyncEngine, client: AsyncClient
) -> None:
    # 200 collinear fixes (> track_simplify_over=50): Douglas-Peucker keeps just the ends.
    await seed(engine, [fix(MMSI, i, 10.0 + i * 0.001, 57.0) for i in range(200)])

    body = (await client.get(f"/vessels/{MMSI}/track")).json()

    assert body["properties"]["points"] == 200
    assert body["properties"]["simplified"] is True
    assert body["geometry"]["coordinates"] == [[10.0, 57.0], [10.199, 57.0]]


async def test_track_does_not_modify_the_table(engine: AsyncEngine, client: AsyncClient) -> None:
    await seed(engine, [fix(MMSI, 0, 10.0, 57.0), fix(MMSI, 1, 10.1, 57.1)])
    await client.get(f"/vessels/{MMSI}/track")
    async with engine.connect() as conn:
        assert await conn.scalar(text("SELECT count(*) FROM positions")) == 2


async def test_request_log_carries_mmsi_and_shard(
    engine: AsyncEngine, client: AsyncClient, capsys: pytest.CaptureFixture[str]
) -> None:
    await seed(engine, [fix(MMSI, 0, 10.0, 57.0)])
    capsys.readouterr()

    await client.get(f"/vessels/{MMSI}/track")

    records = [json.loads(x) for x in capsys.readouterr().out.splitlines() if x.startswith("{")]
    [access] = [r for r in records if r["event"] == "request"]
    assert access["mmsi"] == MMSI
    assert access["shard"] == shard_for(MMSI, 8)
    assert access["status"] == 200
    assert access["request_id"]
