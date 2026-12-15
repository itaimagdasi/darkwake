"""Read side: a vessel's track as GeoJSON, built inside PostGIS."""

from dataclasses import dataclass
from datetime import datetime
from typing import Any

import orjson
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncConnection

# One round trip, and the line never exists in Python: ST_MakeLine aggregates the points in
# time order, ST_Simplify (Douglas-Peucker) thins it only when it is long, and ST_AsGeoJSON
# serialises it. Bounds are [from, to): a half-open window so adjacent windows never share a
# fix. GLITCH rows are evidence of a rejected outlier, not track points, so they are left out.
# geography is cast to geometry because the line/simplify functions work in degrees.
# One fix: ST_MakeLine needs two points, so the lone point itself is returned.
SELECT_TRACK = text(
    """
    WITH pts AS (
        SELECT ts, geom::geometry AS g
        FROM positions
        WHERE mmsi = :mmsi AND ts >= :ts_from AND ts < :ts_to AND kind <> 'GLITCH'
        ORDER BY ts
    ), agg AS (
        SELECT count(*) AS n, min(ts) AS first_ts, max(ts) AS last_ts,
               CASE WHEN count(*) >= 2 THEN ST_MakeLine(g ORDER BY ts)
                    ELSE (array_agg(g))[1] END AS line
        FROM pts
    )
    SELECT n, first_ts, last_ts,
           ST_AsGeoJSON(
               CASE WHEN n > :simplify_over THEN ST_Simplify(line, :tolerance_deg) ELSE line END
           ) AS geometry
    FROM agg
    """
)


@dataclass(frozen=True, slots=True)
class Track:
    points: int  # fixes in the window, before simplification
    first_ts: datetime
    last_ts: datetime
    geometry: dict[str, Any]  # GeoJSON LineString (or Point for a single fix)


async def fetch_track(
    conn: AsyncConnection,
    mmsi: int,
    ts_from: datetime,
    ts_to: datetime,
    simplify_over: int,
    tolerance_deg: float,
) -> Track | None:
    """None when the vessel has no fix in the window."""
    row = (
        await conn.execute(
            SELECT_TRACK,
            {
                "mmsi": mmsi,
                "ts_from": ts_from,
                "ts_to": ts_to,
                "simplify_over": simplify_over,
                "tolerance_deg": tolerance_deg,
            },
        )
    ).one()
    if row.n == 0:
        return None
    return Track(row.n, row.first_ts, row.last_ts, orjson.loads(row.geometry))
