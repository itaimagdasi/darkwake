"""Health endpoints with fake checks: no containers, no database."""

import asyncio
import json

import pytest
from httpx import ASGITransport, AsyncClient
from sqlalchemy.ext.asyncio import create_async_engine

from darkwake.api.app import create_app
from darkwake.api.readiness import Check
from darkwake.config import Settings
from darkwake.observability.logging import configure_logging


async def ok() -> None:
    return None


async def broken() -> None:
    raise ConnectionError("password=hunter2 refused")


async def hangs() -> None:
    await asyncio.sleep(30)


def client_for(checks: dict[str, Check], timeout_s: float = 0.2) -> AsyncClient:
    settings = Settings(readiness_timeout_s=timeout_s)
    # Never connected: health tests must not touch a database.
    engine = create_async_engine("postgresql+asyncpg://u:p@127.0.0.1:1/none")
    app = create_app(settings, engine, checks)
    return AsyncClient(transport=ASGITransport(app=app), base_url="http://test")


@pytest.fixture(autouse=True)
def _json_logs(capsys: pytest.CaptureFixture[str]) -> None:
    # Depends on capsys so logging binds to the captured stdout, not the real one.
    configure_logging("INFO", "json")


async def test_live_ignores_dependencies() -> None:
    async with client_for({"database": broken}) as client:
        response = await client.get("/health/live")
    assert response.status_code == 200
    assert response.json() == {"status": "ok"}


async def test_ready_when_all_checks_pass() -> None:
    async with client_for({"database": ok, "redis": ok}) as client:
        response = await client.get("/health/ready")
    assert response.status_code == 200
    assert response.json() == {"status": "ready", "checks": {"database": "ok", "redis": "ok"}}


async def test_ready_is_503_and_names_the_failed_check() -> None:
    async with client_for({"database": ok, "redis": broken}) as client:
        response = await client.get("/health/ready")
    assert response.status_code == 503
    assert response.json() == {"status": "unready", "checks": {"database": "ok", "redis": "failed"}}


async def test_ready_does_not_leak_error_details() -> None:
    async with client_for({"redis": broken}) as client:
        response = await client.get("/health/ready")
    assert "hunter2" not in response.text


async def test_hung_dependency_times_out_instead_of_hanging() -> None:
    async with client_for({"database": hangs, "redis": ok}, timeout_s=0.1) as client:
        response = await asyncio.wait_for(client.get("/health/ready"), timeout=5)
    assert response.status_code == 503
    assert response.json()["checks"] == {"database": "timeout", "redis": "ok"}


async def test_checks_run_concurrently() -> None:
    async def slow() -> None:
        await asyncio.sleep(0.15)

    async with client_for({"a": slow, "b": slow, "c": slow}, timeout_s=1) as client:
        loop = asyncio.get_running_loop()
        started = loop.time()
        response = await client.get("/health/ready")
        elapsed = loop.time() - started
    assert response.status_code == 200
    assert elapsed < 0.4  # sequential would be >= 0.45


async def test_request_id_is_generated_and_echoed() -> None:
    async with client_for({}) as client:
        generated = await client.get("/health/live")
        echoed = await client.get("/health/live", headers={"x-request-id": "abc"})
    assert len(generated.headers["x-request-id"]) == 32
    assert echoed.headers["x-request-id"] == "abc"


async def test_access_log_line(capsys: pytest.CaptureFixture[str]) -> None:
    async with client_for({}) as client:
        await client.get("/health/live", headers={"x-request-id": "rid-1"})
    records = [json.loads(x) for x in capsys.readouterr().out.splitlines() if x]
    [access] = [r for r in records if r["event"] == "request"]
    assert access["method"] == "GET"
    assert access["path"] == "/health/live"
    assert access["status"] == 200
    assert access["request_id"] == "rid-1"
    assert isinstance(access["duration_ms"], float)


async def test_track_validates_before_touching_the_database(
    capsys: pytest.CaptureFixture[str],
) -> None:
    async with client_for({}) as client:
        bad_mmsi = await client.get("/vessels/123/track")
        naive = await client.get("/vessels/219000123/track", params={"from": "2026-01-01T00:00:00"})
        reversed_ = await client.get(
            "/vessels/219000123/track",
            params={"from": "2026-01-02T00:00:00Z", "to": "2026-01-01T00:00:00Z"},
        )
    assert bad_mmsi.status_code == 422
    assert naive.status_code == 422
    assert "timezone" in naive.json()["detail"]
    assert reversed_.status_code == 422
