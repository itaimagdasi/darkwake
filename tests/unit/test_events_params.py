"""GET /events input handling: cursors, bbox and validation, all before any database access."""

import uuid
from datetime import UTC, datetime

import pytest
from fastapi import HTTPException
from httpx import ASGITransport, AsyncClient
from sqlalchemy.ext.asyncio import create_async_engine

from darkwake.api.app import create_app
from darkwake.api.events import decode_cursor, encode_cursor, parse_bbox
from darkwake.config import Settings


def test_cursor_round_trips_exactly() -> None:
    ts = datetime(2026, 1, 1, 12, 30, 15, 123456, tzinfo=UTC)  # microseconds survive
    event_id = uuid.uuid4()
    assert decode_cursor(encode_cursor(ts, event_id)) == (ts, event_id)


@pytest.mark.parametrize("bad", ["", "%%%", "bm9wZQ==", "YXxi", "MjAyNi0wMS0wMVQwMDowMDowMHx4"])
def test_garbage_cursor_is_a_422_not_a_500(bad: str) -> None:
    with pytest.raises(HTTPException) as err:
        decode_cursor(bad)
    assert err.value.status_code == 422


def test_cursor_without_timezone_is_refused() -> None:
    import base64

    naive = base64.urlsafe_b64encode(f"2026-01-01T00:00:00|{uuid.uuid4()}".encode()).decode()
    with pytest.raises(HTTPException):
        decode_cursor(naive)


def test_bbox_parses() -> None:
    assert parse_bbox("9.5,56.0,12.9,58.0") == (9.5, 56.0, 12.9, 58.0)


@pytest.mark.parametrize(
    "bad", ["1,2,3", "a,b,c,d", "12,56,9,58", "9,58,12,56", "9,56,12,91", "-181,0,0,1", ""]
)
def test_bad_bbox_is_422(bad: str) -> None:
    with pytest.raises(HTTPException) as err:
        parse_bbox(bad)
    assert err.value.status_code == 422


@pytest.fixture
def client() -> AsyncClient:
    # Never connected: every request below must be rejected before it reaches the database.
    engine = create_async_engine("postgresql+asyncpg://u:p@127.0.0.1:1/none")
    app = create_app(Settings(), engine, {})
    return AsyncClient(transport=ASGITransport(app=app), base_url="http://test")


@pytest.mark.parametrize(
    "params",
    [
        {"type": "NOT_A_TYPE"},
        {"status": "MAYBE"},
        {"limit": "0"},
        {"limit": "-5"},
        {"bbox": "1,2,3"},
        {"cursor": "garbage"},
        {"from": "2026-01-01T00:00:00"},  # no timezone
        {"from": "2026-01-02T00:00:00Z", "to": "2026-01-01T00:00:00Z"},
    ],
)
async def test_bad_input_is_422_before_touching_the_database(
    client: AsyncClient, params: dict[str, str]
) -> None:
    async with client:
        response = await client.get("/events", params=params)
    assert response.status_code == 422
