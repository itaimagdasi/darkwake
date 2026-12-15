"""Response models: they define the contract and generate the OpenAPI docs."""

from datetime import datetime
from typing import Literal

from pydantic import BaseModel


class LiveResponse(BaseModel):
    status: Literal["ok"] = "ok"


class ReadyResponse(BaseModel):
    status: Literal["ready", "unready"]
    checks: dict[str, Literal["ok", "failed", "timeout"]]


class TrackProperties(BaseModel):
    mmsi: int
    points: int  # fixes in the window, before simplification
    first_ts: datetime
    last_ts: datetime
    simplified: bool


class TrackFeature(BaseModel):
    type: Literal["Feature"] = "Feature"
    geometry: dict[str, object]  # GeoJSON LineString (a Point for a single fix)
    properties: TrackProperties
