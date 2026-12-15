"""Bulk, idempotent writes of position fixes."""

from collections.abc import Sequence
from datetime import UTC, datetime, timedelta

from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncConnection

from darkwake.domain.models import StoredFix

# Raw SQL (not the ORM) on the hot path: one statement, explicit about the PostGIS call,
# and executemany lets asyncpg send the whole batch against one prepared statement.
# ST_MakePoint takes (x, y) = (lon, lat): the classic bug is passing (lat, lon).
INSERT_POSITIONS = text(
    """
    INSERT INTO positions (mmsi, ts, geom, sog_kn, cog_deg, heading_deg, nav_status, kind)
    VALUES (
        :mmsi, :ts, ST_SetSRID(ST_MakePoint(:lon, :lat), 4326)::geography,
        :sog, :cog, :hdg, :nav, CAST(:kind AS position_kind)
    )
    ON CONFLICT (mmsi, ts) DO NOTHING
    """
)


def ms_to_datetime(ts_ms: int) -> datetime:
    """Exact: ``fromtimestamp(ts_ms / 1000)`` goes through a float and can be off by 1 µs."""
    seconds, millis = divmod(ts_ms, 1000)
    return datetime.fromtimestamp(seconds, UTC) + timedelta(milliseconds=millis)


async def insert_positions(conn: AsyncConnection, fixes: Sequence[StoredFix]) -> int:
    """Insert fixes; existing (mmsi, ts) keys are left alone. Returns rows *sent*.

    Duplicates within the batch are dropped here first (DMA is ~38% exact duplicates), so
    the database does less work. The first fix for a key wins, kind included, which is
    deterministic because the input order is the stream order: a fix that is both sampled
    and an anchor is stored once, under whichever reason came first (D5 rule 5).
    """
    rows: dict[tuple[int, int], dict[str, object]] = {}
    for fix in fixes:
        r = fix.report
        key = (r.mmsi, r.ts_ms)
        if key in rows:
            continue
        rows[key] = {
            "mmsi": r.mmsi,
            "ts": ms_to_datetime(r.ts_ms),
            "lon": r.lon,
            "lat": r.lat,
            "sog": r.sog_kn,
            "cog": r.cog_deg,
            "hdg": r.heading_deg,
            "nav": int(r.nav_status),
            "kind": fix.kind.value,
        }
    if rows:
        await conn.execute(INSERT_POSITIONS, list(rows.values()))
    return len(rows)
