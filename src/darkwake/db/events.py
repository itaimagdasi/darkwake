"""Idempotent writes of anomaly events (DESIGN §5.1).

OPEN/instant events:  ``INSERT ... ON CONFLICT (event_key) DO NOTHING``
CLOSE:                ``UPDATE ... SET status, end_ts, geom, score, details
                       WHERE event_key = :k AND status = 'OPEN'``

Both are no-ops the second time, so a re-delivered batch, or a whole replay, converges to
the same rows. ``RETURNING`` says which rows were new, which is what lets a caller count
(and log) real inserts separately from redeliveries.
"""

from collections.abc import Sequence
from dataclasses import dataclass

import orjson
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncConnection

from darkwake.db.positions import ms_to_datetime
from darkwake.domain.events import AnomalyEvent, AnomalyStatus, AnomalyType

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

# The CLOSE carries what only the end can know: for a DARK_GAP the line from the last-seen
# to the reappearance point, duration, displacement and implied speed (§6.2). ``details`` is
# merged (``||``, right side wins), so evidence recorded at OPEN (e.g. ``deadline_ms``) stays.
CLOSE_EVENT = text(
    """
    UPDATE anomaly_events
       SET status = 'CLOSED',
           end_ts = :end_ts,
           geom = ST_GeogFromText(:wkt),
           score = :score,
           details = details || CAST(:details AS jsonb),
           updated_at = now()
     WHERE event_key = :event_key AND status = 'OPEN'
    """
)

# Types with an OPEN phase: their CLOSED event updates the OPEN row. Anything else (a
# TELEPORT) is instantaneous and is inserted already CLOSED.
_HAS_OPEN_PHASE = frozenset({AnomalyType.DARK_GAP, AnomalyType.RENDEZVOUS})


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


async def close_event(conn: AsyncConnection, event: AnomalyEvent) -> bool:
    """Close the OPEN row ``event`` belongs to, with the end's geometry, score and details.

    False if the row was unknown or already closed (a redelivery): the first CLOSE wins,
    like the first INSERT does.
    """
    if event.status is not AnomalyStatus.CLOSED or event.end_ts_ms is None:
        raise ValueError(f"not a CLOSED event: {event.key} {event.status}")
    row = _row(event)
    result = await conn.execute(
        CLOSE_EVENT,
        {k: row[k] for k in ("event_key", "end_ts", "wkt", "score", "details")},
    )
    return bool(result.rowcount)


@dataclass
class EventWrites:
    inserted: int = 0  # new rows
    closed: int = 0  # OPEN rows closed
    noop: int = 0  # redeliveries: already there / already closed


async def write_events(conn: AsyncConnection, events: Sequence[AnomalyEvent]) -> EventWrites:
    """Apply events in order: an OPEN must be inserted before its CLOSE updates it."""
    writes = EventWrites()
    for event in events:
        if event.status is AnomalyStatus.CLOSED and event.type in _HAS_OPEN_PHASE:
            if await close_event(conn, event):
                writes.closed += 1
            else:
                writes.noop += 1
        elif await insert_events(conn, [event]):
            writes.inserted += 1
        else:
            writes.noop += 1
    return writes
