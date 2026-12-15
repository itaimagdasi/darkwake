"""Idempotent writes of anomaly events (DESIGN §5.1).

OPEN/instant events:  ``INSERT ... ON CONFLICT (event_key) DO NOTHING``
CLOSE:                ``UPDATE ... WHERE event_key = :k AND status = 'OPEN'``

Both are no-ops the second time, so a re-delivered batch, or a whole replay, converges to
the same rows. ``RETURNING`` says which rows were new, which is what lets a caller count
(and log) real inserts separately from redeliveries.
"""

from collections.abc import Sequence

import orjson
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncConnection

from darkwake.db.positions import ms_to_datetime
from darkwake.domain.events import AnomalyEvent

INSERT_EVENT = text(
    """
    INSERT INTO anomaly_events (
        id, event_key, type, status, mmsi, other_mmsi, start_ts, end_ts,
        geom, score, details, detector_version
    )
    VALUES (
        :id, :event_key, CAST(:type AS anomaly_type), CAST(:status AS anomaly_status),
        :mmsi, :other_mmsi, :start_ts, :end_ts,
        ST_GeogFromText(:wkt), :score, CAST(:details AS jsonb), :detector_version
    )
    ON CONFLICT (event_key) DO NOTHING
    RETURNING event_key
    """
)

CLOSE_EVENT = text(
    """
    UPDATE anomaly_events
       SET status = 'CLOSED', end_ts = :end_ts, updated_at = now()
     WHERE event_key = :event_key AND status = 'OPEN'
    """
)


def _row(event: AnomalyEvent) -> dict[str, object]:
    return {
        "id": event.id,
        "event_key": event.key,
        "type": event.type.value,
        "status": event.status.value,
        "mmsi": event.mmsi,
        "other_mmsi": event.other_mmsi,
        "start_ts": ms_to_datetime(event.start_ts_ms),
        "end_ts": None if event.end_ts_ms is None else ms_to_datetime(event.end_ts_ms),
        "wkt": event.geom_wkt,
        "score": event.score,
        # sort_keys: same details -> same bytes, whatever order the dict was built in (P3).
        "details": orjson.dumps(event.details, option=orjson.OPT_SORT_KEYS).decode(),
        "detector_version": event.detector_version,
    }


async def insert_events(conn: AsyncConnection, events: Sequence[AnomalyEvent]) -> list[str]:
    """Insert events; returns the keys that were *new*. Existing keys are left untouched.

    One statement per event (not executemany): ``RETURNING`` is not available from
    executemany, and event volume is orders of magnitude below position volume.
    Duplicates inside ``events`` are fine: the second hits the conflict.
    """
    inserted: list[str] = []
    for event in events:
        result = await conn.execute(INSERT_EVENT, _row(event))
        if result.first() is not None:
            inserted.append(event.key)
    return inserted


async def close_event(conn: AsyncConnection, key: str, end_ts_ms: int) -> bool:
    """Close an OPEN event. False if it was unknown or already closed (a redelivery)."""
    result = await conn.execute(
        CLOSE_EVENT, {"event_key": key, "end_ts": ms_to_datetime(end_ts_ms)}
    )
    return bool(result.rowcount)
