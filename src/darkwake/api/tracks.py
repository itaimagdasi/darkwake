from datetime import UTC, datetime
from typing import Annotated

from fastapi import APIRouter, HTTPException, Path, Query, Request
from sqlalchemy.ext.asyncio import AsyncEngine
from structlog.contextvars import bind_contextvars

from darkwake.api.schemas import TrackFeature, TrackProperties
from darkwake.db.tracks import fetch_track
from darkwake.domain.models import MMSI_MAX, MMSI_MIN
from darkwake.stream.sharding import shard_for

router = APIRouter(prefix="/vessels", tags=["vessels"])

EPOCH = datetime(1970, 1, 1, tzinfo=UTC)
FAR_FUTURE = datetime(9999, 1, 1, tzinfo=UTC)


@router.get(
    "/{mmsi}/track",
    response_model=TrackFeature,
    responses={404: {"description": "no positions for this vessel in the window"}},
)
async def vessel_track(
    request: Request,
    mmsi: Annotated[int, Path(ge=MMSI_MIN, le=MMSI_MAX, description="9-digit ship MMSI")],
    ts_from: Annotated[
        datetime | None, Query(alias="from", description="inclusive, timezone required")
    ] = None,
    ts_to: Annotated[
        datetime | None, Query(alias="to", description="exclusive, timezone required")
    ] = None,
) -> TrackFeature:
    """The vessel's track as a GeoJSON Feature (LineString), oldest fix first."""
    settings = request.app.state.settings
    # Every log line for this request now says which vessel, and which shard owns it.
    bind_contextvars(mmsi=mmsi, shard=shard_for(mmsi, settings.shard_count))
    for name, value in (("from", ts_from), ("to", ts_to)):
        # A naive datetime would be silently interpreted in the server's zone.
        if value is not None and value.tzinfo is None:
            raise HTTPException(422, f"'{name}' must include a timezone, e.g. 2026-01-01T00:00:00Z")
    lo, hi = ts_from or EPOCH, ts_to or FAR_FUTURE
    if lo >= hi:
        raise HTTPException(422, "'from' must be earlier than 'to'")

    engine: AsyncEngine = request.app.state.engine
    async with engine.connect() as conn:
        track = await fetch_track(
            conn,
            mmsi,
            lo,
            hi,
            settings.track_simplify_over,
            settings.track_simplify_tolerance_deg,
        )
    if track is None:
        raise HTTPException(404, "no positions for this vessel in the requested window")
    return TrackFeature(
        geometry=track.geometry,
        properties=TrackProperties(
            mmsi=mmsi,
            points=track.points,
            first_ts=track.first_ts,
            last_ts=track.last_ts,
            simplified=track.points > settings.track_simplify_over,
        ),
    )
