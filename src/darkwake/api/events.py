"""``GET /events``: filtered, keyset-paginated (DESIGN §7.1)."""

import base64
import binascii
import uuid
from datetime import datetime
from typing import Annotated

from fastapi import APIRouter, HTTPException, Query, Request
from sqlalchemy.ext.asyncio import AsyncEngine

from darkwake.api.schemas import EventDetail, EventPage, event_out
from darkwake.db.event_queries import EventFilter, fetch_event, fetch_events
from darkwake.detectors.spatial_index import cell_boundary
from darkwake.domain.events import AnomalyStatus, AnomalyType

router = APIRouter(prefix="/events", tags=["events"])


def encode_cursor(ts: datetime, event_id: uuid.UUID) -> str:
    """Opaque to clients: they pass it back untouched. It is the last row's sort key."""
    return base64.urlsafe_b64encode(f"{ts.isoformat()}|{event_id}".encode()).decode()


def decode_cursor(cursor: str) -> tuple[datetime, uuid.UUID]:
    try:
        ts_text, id_text = base64.urlsafe_b64decode(cursor.encode()).decode().split("|")
        ts = datetime.fromisoformat(ts_text)
        if ts.tzinfo is None:
            raise ValueError("naive timestamp")
        return ts, uuid.UUID(id_text)
    except (ValueError, binascii.Error, UnicodeDecodeError) as exc:
        raise HTTPException(422, "invalid cursor") from exc


def parse_bbox(text: str) -> tuple[float, float, float, float]:
    try:
        min_lon, min_lat, max_lon, max_lat = (float(p) for p in text.split(","))
    except ValueError as exc:
        raise HTTPException(422, "bbox must be minLon,minLat,maxLon,maxLat") from exc
    if not (-180 <= min_lon <= max_lon <= 180 and -90 <= min_lat <= max_lat <= 90):
        # No antimeridian wrap: the region is the Danish straits (DESIGN §2).
        raise HTTPException(422, "bbox out of range, or min greater than max")
    return min_lon, min_lat, max_lon, max_lat


@router.get("", response_model=EventPage)
async def list_events(
    request: Request,
    type_: Annotated[AnomalyType | None, Query(alias="type")] = None,
    status: AnomalyStatus | None = None,
    bbox: Annotated[str | None, Query(description="minLon,minLat,maxLon,maxLat")] = None,
    ts_from: Annotated[
        datetime | None, Query(alias="from", description="start_ts >=, timezone required")
    ] = None,
    ts_to: Annotated[
        datetime | None, Query(alias="to", description="start_ts <, timezone required")
    ] = None,
    limit: Annotated[int | None, Query(ge=1)] = None,
    cursor: Annotated[str | None, Query(description="next_cursor of the previous page")] = None,
) -> EventPage:
    """Newest first. Page with ``next_cursor``; repeat the same filters on every page."""
    settings = request.app.state.settings
    for name, value in (("from", ts_from), ("to", ts_to)):
        if value is not None and value.tzinfo is None:
            raise HTTPException(422, f"'{name}' must include a timezone, e.g. 2026-01-01T00:00:00Z")
    if ts_from is not None and ts_to is not None and ts_from >= ts_to:
        raise HTTPException(422, "'from' must be earlier than 'to'")
    page_size = min(limit or settings.events_default_limit, settings.events_max_limit)
    flt = EventFilter(
        type=type_,
        status=status,
        bbox=parse_bbox(bbox) if bbox else None,
        ts_from=ts_from,
        ts_to=ts_to,
    )
    after = decode_cursor(cursor) if cursor else None

    engine: AsyncEngine = request.app.state.engine
    async with engine.connect() as conn:
        # One extra row says whether another page exists, without a COUNT(*).
        rows = await fetch_events(conn, flt, page_size + 1, after)
    page = rows[:page_size]
    more = len(rows) > page_size
    return EventPage(
        items=[event_out(r) for r in page],
        next_cursor=encode_cursor(page[-1].start_ts, page[-1].id) if more else None,
    )


@router.get(
    "/{event_id}",
    response_model=EventDetail,
    responses={404: {"description": "no such event"}},
)
async def get_event(request: Request, event_id: uuid.UUID) -> EventDetail:
    """One event with its geometry, the detector's evidence, and (rendezvous) the H3 cell."""
    engine: AsyncEngine = request.app.state.engine
    async with engine.connect() as conn:
        found = await fetch_event(conn, event_id)
    if found is None:
        raise HTTPException(404, "no such event")
    out = event_out(found.event)
    hexagon: dict[str, object] | None = None
    if found.event.type is AnomalyType.RENDEZVOUS:
        # The stage's own resolution, so the cell drawn is the cell the join used.
        ring = cell_boundary(found.event.lat, found.event.lon)
        hexagon = {"type": "Polygon", "coordinates": [[list(p) for p in ring]]}
    return EventDetail(
        **out.model_dump(), geometry=found.geometry, hex=hexagon, details=found.details
    )
