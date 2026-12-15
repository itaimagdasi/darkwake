"""Read side of ``anomaly_events``: keyset-paginated listing and the latest-N snapshot.

Keyset, not OFFSET (DESIGN §7.1): ``ORDER BY start_ts DESC, id DESC`` plus the row-value
comparison ``(start_ts, id) < (:ts, :id)`` is answered straight from the
``anomaly_events_start_id`` index in constant time per page, however deep the page. OFFSET
would read and discard every earlier row, and would also skip or repeat rows when events are
inserted while the client pages (the feed is live). ``id`` is the tiebreaker: many events can
share a ``start_ts``, and without a unique second key a page boundary inside such a run would
lose rows.
"""

import uuid
from collections.abc import Sequence
from dataclasses import dataclass
from datetime import datetime
from typing import Any

import orjson
from sqlalchemy import Row, text
from sqlalchemy.ext.asyncio import AsyncConnection

from darkwake.domain.events import AnomalyStatus, AnomalyType

# The representative point is what the live notice carries (AnomalyEvent.lat/lon): the point
# itself, or, for a line (a gap's CLOSE, a teleport), its end. Using the same rule keeps a
# marker from jumping when a snapshot row is replaced by its live update.
_POINT = "CASE WHEN ST_GeometryType(g) = 'ST_LineString' THEN ST_EndPoint(g) ELSE g END"


@dataclass(frozen=True, slots=True)
class EventRow:
    id: uuid.UUID
    type: AnomalyType
    status: AnomalyStatus
    mmsi: int
    other_mmsi: int | None
    start_ts: datetime
    end_ts: datetime | None
    score: float
    lat: float
    lon: float


@dataclass(frozen=True, slots=True)
class EventFilter:
    type: AnomalyType | None = None
    status: AnomalyStatus | None = None
    bbox: tuple[float, float, float, float] | None = None  # min_lon, min_lat, max_lon, max_lat
    ts_from: datetime | None = None  # inclusive, on start_ts
    ts_to: datetime | None = None  # exclusive


def _to_row(r: Row[Any]) -> EventRow:
    return EventRow(
        id=r.id,
        type=AnomalyType(r.type),
        status=AnomalyStatus(r.status),
        mmsi=r.mmsi,
        other_mmsi=r.other_mmsi,
        start_ts=r.start_ts,
        end_ts=r.end_ts,
        score=float(r.score),
        lat=float(r.lat),
        lon=float(r.lon),
    )


async def fetch_events(
    conn: AsyncConnection,
    flt: EventFilter,
    limit: int,
    after: tuple[datetime, uuid.UUID] | None = None,
) -> Sequence[EventRow]:
    """Up to ``limit`` events, newest first, strictly after the ``after`` position.

    Every predicate is optional and added only when set, so the planner sees a plain query
    for each combination. Values are always bound parameters, never interpolated.
    """
    where: list[str] = []
    params: dict[str, object] = {"limit": limit}
    if flt.type is not None:
        where.append("type = CAST(:type AS anomaly_type)")
        params["type"] = flt.type.value
    if flt.status is not None:
        where.append("status = CAST(:status AS anomaly_status)")
        params["status"] = flt.status.value
    if flt.bbox is not None:
        where.append("ST_Intersects(geom, ST_MakeEnvelope(:x0, :y0, :x1, :y1, 4326)::geography)")
        params |= dict(zip(("x0", "y0", "x1", "y1"), flt.bbox, strict=True))
    if flt.ts_from is not None:
        where.append("start_ts >= :ts_from")
        params["ts_from"] = flt.ts_from
    if flt.ts_to is not None:
        where.append("start_ts < :ts_to")
        params["ts_to"] = flt.ts_to
    if after is not None:
        where.append("(start_ts, id) < (:after_ts, :after_id)")
        params["after_ts"], params["after_id"] = after

    # Filter, order and limit on the table itself so the indexes can serve them; the point
    # extraction runs on the (at most `limit`) surviving rows only.
    clause = f"WHERE {' AND '.join(where)}" if where else ""
    sql = f"""
        SELECT id, type::text AS type, status::text AS status, mmsi, other_mmsi,
               start_ts, end_ts, score,
               ST_Y({_POINT}) AS lat, ST_X({_POINT}) AS lon
        FROM (
            SELECT *, geom::geometry AS g FROM anomaly_events {clause}
            ORDER BY start_ts DESC, id DESC LIMIT :limit
        ) e
        ORDER BY start_ts DESC, id DESC
    """
    result = await conn.execute(text(sql), params)
    return [_to_row(r) for r in result]


@dataclass(frozen=True, slots=True)
class EventDetailRow:
    event: EventRow
    geometry: dict[str, Any]  # GeoJSON of the stored geometry (point, or line from -> to)
    details: dict[str, Any]  # what the detector recorded when it raised the event


async def fetch_event(conn: AsyncConnection, event_id: uuid.UUID) -> EventDetailRow | None:
    row = (
        await conn.execute(
            text(
                f"""
                SELECT id, type::text AS type, status::text AS status, mmsi, other_mmsi,
                       start_ts, end_ts, score,
                       ST_Y({_POINT}) AS lat, ST_X({_POINT}) AS lon,
                       ST_AsGeoJSON(g) AS geometry, details
                FROM (SELECT *, geom::geometry AS g FROM anomaly_events WHERE id = :id) e
                """
            ),
            {"id": event_id},
        )
    ).one_or_none()
    if row is None:
        return None
    return EventDetailRow(_to_row(row), orjson.loads(row.geometry), dict(row.details))
