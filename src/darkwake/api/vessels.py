"""``GET /vessels``: latest position per vessel in a box (the UI polls it every 2 s)."""

from typing import Annotated

from fastapi import APIRouter, Query, Request
from sqlalchemy.ext.asyncio import AsyncEngine

from darkwake.api.events import parse_bbox
from darkwake.api.schemas import VesselOut, VesselsResponse
from darkwake.db.vessels import fetch_latest

router = APIRouter(prefix="/vessels", tags=["vessels"])


@router.get("", response_model=VesselsResponse)
async def list_vessels(
    request: Request,
    bbox: Annotated[str, Query(description="minLon,minLat,maxLon,maxLat")],
) -> VesselsResponse:
    settings = request.app.state.settings
    engine: AsyncEngine = request.app.state.engine
    async with engine.connect() as conn:
        # One extra row says the cap cut the answer short, without a COUNT(*).
        as_of, rows = await fetch_latest(
            conn, parse_bbox(bbox), settings.vessels_window_s, settings.vessels_max + 1
        )
    return VesselsResponse(
        as_of=as_of,
        vessels=[
            VesselOut(
                mmsi=r.mmsi, ts=r.ts, lat=r.lat, lon=r.lon, sog_kn=r.sog_kn, cog_deg=r.cog_deg
            )
            for r in rows[: settings.vessels_max]
        ],
        truncated=len(rows) > settings.vessels_max,
    )
