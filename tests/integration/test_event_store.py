"""Slice 2.3 "done when": duplicate delivery -> one row (DESIGN §5.1, §5.2)."""

from dataclasses import replace

import pytest
import redis.asyncio as aioredis
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncEngine

from darkwake.db.events import close_event, insert_events, write_events
from darkwake.domain.events import (
    AnomalyEvent,
    AnomalyStatus,
    AnomalyType,
    line_wkt,
    point_wkt,
)
from darkwake.stream.codec import PAYLOAD_FIELD, decode_event
from darkwake.stream.events import EVENTS_STREAM, EventPublisher

pytestmark = pytest.mark.integration

M1, M2 = 219_000_001, 219_000_002
T = 1_717_243_200_000


def teleport(mmsi: int = M1, start: int = T) -> AnomalyEvent:
    return AnomalyEvent(
        type=AnomalyType.TELEPORT,
        status=AnomalyStatus.CLOSED,
        mmsi=mmsi,
        start_ts_ms=start,
        end_ts_ms=start,
        score=0.7,
        geom_wkt=line_wkt(10.0, 57.0, 10.0, 58.0),
        lat=58.0,
        lon=10.0,
        detector_version="spoof/1",
        details={"b": 2, "a": 1},
    )


def gap(start: int = T) -> AnomalyEvent:
    return AnomalyEvent(
        type=AnomalyType.DARK_GAP,
        status=AnomalyStatus.OPEN,
        mmsi=M1,
        start_ts_ms=start,
        score=0.4,
        geom_wkt=point_wkt(10.0, 57.0),
        lat=57.0,
        lon=10.0,
        detector_version="gap/1",
    )


async def payloads(client: aioredis.Redis) -> list[bytes]:
    entries = await client.xrange(EVENTS_STREAM)
    out: list[bytes] = []
    for _, fields in entries or []:
        assert fields is not None
        value = fields[PAYLOAD_FIELD.encode()]
        assert isinstance(value, bytes)
        out.append(value)
    return out


async def count(engine: AsyncEngine) -> int:
    async with engine.connect() as conn:
        return int(await conn.scalar(text("SELECT count(*) FROM anomaly_events")) or 0)


async def test_duplicate_delivery_gives_one_row(engine: AsyncEngine) -> None:
    event = teleport()
    async with engine.begin() as conn:
        assert await insert_events(conn, [event]) == [event.key]
    async with engine.begin() as conn:  # the redelivered batch
        assert await insert_events(conn, [event]) == []
    async with engine.begin() as conn:  # duplicates inside one batch
        assert await insert_events(conn, [event, event]) == []
    assert await count(engine) == 1


async def test_row_content_and_deterministic_id(engine: AsyncEngine) -> None:
    event = teleport()
    async with engine.begin() as conn:
        await insert_events(conn, [event])
        row = (
            await conn.execute(
                text(
                    "SELECT id::text, event_key, type::text, status::text, mmsi, other_mmsi,"
                    " start_ts, end_ts, score, details::text, detector_version,"
                    " ST_AsText(geom::geometry) AS wkt FROM anomaly_events"
                )
            )
        ).one()
    assert row.id == str(event.id)
    assert (row.event_key, row.type, row.status) == (event.key, "TELEPORT", "CLOSED")
    assert row.other_mmsi is None
    assert row.start_ts == row.end_ts
    assert int(row.start_ts.timestamp() * 1000) == T
    assert row.wkt == "LINESTRING(10 57,10 58)"
    assert row.detector_version == "spoof/1"
    assert row.details == '{"a": 1, "b": 2}'  # jsonb normalises; keys sorted either way


async def test_conflicting_redelivery_does_not_overwrite(engine: AsyncEngine) -> None:
    """DO NOTHING means first writer wins: a replay never rewrites history."""
    async with engine.begin() as conn:
        await insert_events(conn, [teleport()])
        await insert_events(conn, [replace(teleport(), score=0.1)])
        score = await conn.scalar(text("SELECT score FROM anomaly_events"))
    assert score == pytest.approx(0.7)


def gap_closed(end: int, start: int = T, km: float = 37.0) -> AnomalyEvent:
    """The CLOSE half of :func:`gap`: same key, the end's geometry and measurements."""
    duration_min = (end - start) / 60_000
    return replace(
        gap(start),
        status=AnomalyStatus.CLOSED,
        end_ts_ms=end,
        score=0.9,
        geom_wkt=line_wkt(10.0, 57.0, 10.5, 57.25),
        lat=57.25,
        lon=10.5,
        details={
            "duration_min": duration_min,
            "displacement_km": km,
            "implied_kn": km / 1.852 / (duration_min / 60),
        },
    )


async def test_open_then_close_is_idempotent(engine: AsyncEngine) -> None:
    event = gap()
    async with engine.begin() as conn:
        await insert_events(conn, [event])
        assert await close_event(conn, gap_closed(T + 3_600_000)) is True
        assert await close_event(conn, gap_closed(T + 9_999_999)) is False  # redelivered CLOSE
        assert await close_event(conn, gap_closed(T + 1, start=T - 1)) is False  # unknown key
        row = (await conn.execute(text("SELECT status::text, end_ts FROM anomaly_events"))).one()
    assert row.status == "CLOSED"
    assert int(row.end_ts.timestamp() * 1000) == T + 3_600_000  # the first close won


async def test_close_persists_the_gap_line_and_measurements(engine: AsyncEngine) -> None:
    """Carry-over from 2.4: the CLOSE row holds what only the reappearance can tell."""
    opened = replace(gap(), details={"deadline_ms": T + 1_800_000, "displacement_km": None})
    closed = gap_closed(T + 3_600_000)
    async with engine.begin() as conn:
        await insert_events(conn, [opened])
        await close_event(conn, closed)
        row = (
            await conn.execute(
                text("SELECT ST_AsText(geom::geometry) AS wkt, score, details FROM anomaly_events")
            )
        ).one()
    assert row.wkt == "LINESTRING(10 57,10.5 57.25)"  # from last-seen to reappearance
    assert row.score == pytest.approx(0.9)
    assert row.details["duration_min"] == pytest.approx(60.0)
    assert row.details["displacement_km"] == pytest.approx(37.0)  # CLOSE overrides OPEN's key
    assert row.details["implied_kn"] == pytest.approx(37.0 / 1.852)
    assert row.details["deadline_ms"] == T + 1_800_000  # OPEN-only evidence is kept


async def test_close_refuses_an_event_that_is_not_closed(engine: AsyncEngine) -> None:
    async with engine.begin() as conn:
        with pytest.raises(ValueError, match="not a CLOSED event"):
            await close_event(conn, gap())


async def test_write_events_applies_open_close_and_instant_in_order(engine: AsyncEngine) -> None:
    events = [gap(), teleport(M2), gap_closed(T + 3_600_000)]
    async with engine.begin() as conn:
        first = await write_events(conn, events)
    async with engine.begin() as conn:  # the redelivered batch
        again = await write_events(conn, events)
    assert (first.inserted, first.closed, first.noop) == (2, 1, 0)
    assert (again.inserted, again.closed, again.noop) == (0, 0, 3)
    async with engine.connect() as conn:
        rows = (
            await conn.execute(
                text("SELECT type::text, status::text FROM anomaly_events ORDER BY type")
            )
        ).all()
    assert [tuple(r) for r in rows] == [("DARK_GAP", "CLOSED"), ("TELEPORT", "CLOSED")]


async def test_reinserting_an_open_event_after_close_does_not_reopen(
    engine: AsyncEngine,
) -> None:
    event = gap()
    async with engine.begin() as conn:
        await insert_events(conn, [event])
        await close_event(conn, gap_closed(T + 1000))
        await insert_events(conn, [event])  # replay of the OPEN after the CLOSE
        status = await conn.scalar(text("SELECT status::text FROM anomaly_events"))
    assert status == "CLOSED"


async def test_database_rejects_inconsistent_rows(engine: AsyncEngine) -> None:
    from sqlalchemy.exc import IntegrityError

    async with engine.connect() as conn:
        with pytest.raises(IntegrityError):  # CLOSED without end_ts
            await conn.execute(
                text(
                    "INSERT INTO anomaly_events (id, event_key, type, status, mmsi, start_ts,"
                    " geom, score, details, detector_version) VALUES (gen_random_uuid(), 'k',"
                    " 'TELEPORT', 'CLOSED', 219000001, now(),"
                    " ST_GeogFromText('POINT(0 0)'), 0.5, '{}', 'x')"
                )
            )


async def test_publish_and_decode(redis_async: aioredis.Redis) -> None:
    events = [teleport(), gap()]
    assert await EventPublisher(redis_async).publish(events) == 2
    notices = [decode_event(p) for p in await payloads(redis_async)]
    assert [n.id for n in notices] == [str(e.id) for e in events]
    assert [n.op for n in notices] == ["close", "open"]


async def test_republish_is_identical_so_consumers_can_dedupe(
    redis_async: aioredis.Redis,
) -> None:
    pub = EventPublisher(redis_async)
    await pub.publish([teleport()])
    await pub.publish([teleport()])  # crash between XADD and XACK -> published again
    sent = await payloads(redis_async)
    assert len(sent) == 2  # at-least-once on the wire...
    assert len(set(sent)) == 1  # ...but byte-identical, with the same id


async def test_stream_is_bounded(redis_async: aioredis.Redis) -> None:
    pub = EventPublisher(redis_async, maxlen=10)
    await pub.publish([teleport(start=T + i) for i in range(500)])
    assert await redis_async.xlen(EVENTS_STREAM) < 500  # approximate trim, bounded
