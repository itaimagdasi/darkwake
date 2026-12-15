"""Prometheus exposition: the API route, route-template labels, and the CPU gauge."""

import pytest
from httpx import ASGITransport, AsyncClient
from sqlalchemy.ext.asyncio import create_async_engine

from darkwake.api.app import create_app
from darkwake.config import Settings
from darkwake.observability import metrics
from darkwake.observability.logging import configure_logging


@pytest.fixture(autouse=True)
def _quiet_logs(capsys: pytest.CaptureFixture[str]) -> None:
    configure_logging("WARNING", "json")


def make_client() -> AsyncClient:
    engine = create_async_engine("postgresql+asyncpg://u:p@127.0.0.1:1/none")
    app = create_app(Settings(), engine, {})
    return AsyncClient(transport=ASGITransport(app=app), base_url="http://test")


def sample(text: str, name: str, labels: str = "") -> float:
    """The value of one exposition line, e.g. ``darkwake_api_requests_total{...}``."""
    prefix = f"{name}{labels} "
    (line,) = [ln for ln in text.splitlines() if ln.startswith(prefix)]
    return float(line.rsplit(" ", 1)[1])


async def test_metrics_endpoint_serves_the_registry() -> None:
    async with make_client() as client:
        response = await client.get("/metrics")
    assert response.status_code == 200
    assert response.headers["content-type"].startswith("text/plain")
    body = response.text
    for name in (
        "darkwake_entries_processed_total",
        "darkwake_ingest_to_commit_seconds_bucket",
        "darkwake_process_cpu_seconds",
        "darkwake_events_total",
    ):
        assert name in body


async def test_requests_are_labelled_by_route_template_not_raw_path() -> None:
    async with make_client() as client:
        before = (await client.get("/metrics")).text
        await client.get("/health/live")
        await client.get("/no/such/path/123")
        after = (await client.get("/metrics")).text

    live = 'darkwake_api_requests_total{route="/health/live",status="200"}'
    assert sample(after, "darkwake_api_requests_total", '{route="/health/live",status="200"}') >= 1
    assert live in after
    # An unknown path never becomes a label value (unbounded cardinality).
    assert "/no/such/path" not in after
    assert 'route="unmatched"' in after
    del before


def test_cpu_gauge_is_a_positive_number() -> None:
    assert sample(metrics.render().decode(), "darkwake_process_cpu_seconds") > 0
