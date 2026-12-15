"""Read side: the latest known position of every vessel in a box (the map's dots)."""

from dataclasses import dataclass
from datetime import datetime

from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncConnection

# "Now" is the newest fix in the table, not the wall clock: under replay the data is hours
# or years old, and a wall-clock window would always be empty. The newest fix comes from the
# btree on ts (migration 0005, an index scan of one row); the window then bounds the second
# query to recent rows, so its cost does not grow with history.
SELECT_AS_OF = text("SELECT max(ts) FROM positions")

# DISTINCT ON keeps the latest row per vessel. GLITCH rows are rejected outliers, not
# positions. A vessel whose last fix is older than the window is simply not shown: a ship
# that went dark leaves the map, and its alert takes over.
SELECT_LATEST = text(
    """
    SELECT DISTINCT ON (mmsi)
           mmsi, ts, ST_X(geom::geometry) AS lon, ST_Y(geom::geometry) AS lat, sog_kn, cog_deg
    FROM positions
    WHERE ts > CAST(:as_of AS timestamptz) - make_interval(secs => CAST(:window_s AS float8))
      AND ts <= CAST(:as_of AS timestamptz)
      AND kind <> 'GLITCH'
      AND geom && ST_MakeEnvelope(:x0, :y0, :x1, :y1, 4326)::geography
    ORDER BY mmsi, ts DESC
    LIMIT :limit
    """
)


@dataclass(frozen=True, slots=True)
class VesselRow:
    mmsi: int
    ts: datetime
    lon: float
    lat: float
    sog_kn: float | None
    cog_deg: float | None


async def fetch_latest(
    conn: AsyncConnection,
    bbox: tuple[float, float, float, float],
    window_s: float,
    limit: int,
) -> tuple[datetime | None, list[VesselRow]]:
    """``(as_of, vessels)``; ``as_of`` is the newest fix anywhere (None: empty table)."""
    as_of: datetime | None = await conn.scalar(SELECT_AS_OF)
    if as_of is None:
        return None, []
    result = await conn.execute(
        SELECT_LATEST,
        {"as_of": as_of, "window_s": window_s, "limit": limit}
        | dict(zip(("x0", "y0", "x1", "y1"), bbox, strict=True)),
    )
    rows = [
        VesselRow(r.mmsi, r.ts, float(r.lon), float(r.lat), r.sog_kn, r.cog_deg) for r in result
    ]
    return as_of, rows
