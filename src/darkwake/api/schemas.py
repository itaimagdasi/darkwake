"""Response models: they define the contract and generate the OpenAPI docs."""

from dataclasses import asdict
from datetime import datetime
from typing import Literal
from uuid import UUID

from pydantic import BaseModel

from darkwake.db.event_queries import EventRow
from darkwake.db.positions import ms_to_datetime
from darkwake.domain.events import AnomalyStatus, AnomalyType
from darkwake.stream.codec import EventNotice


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


class EventOut(BaseModel):
    """One anomaly, as the REST list and the WebSocket both describe it.

    ``lat``/``lon`` is the representative point (the event's point, or the end of its line);
    the full geometry and evidence come from ``GET /events/{id}``.
    """

    id: UUID
    type: AnomalyType
    status: AnomalyStatus
    mmsi: int
    other_mmsi: int | None
    start_ts: datetime
    end_ts: datetime | None
    score: float
    lat: float
    lon: float


class EventPage(BaseModel):
    items: list[EventOut]
    next_cursor: str | None  # pass back as ?cursor= for the next (older) page; None = the end


class EventMessage(EventOut):
    """A WebSocket frame. ``snapshot`` = state read from the database on connect; ``open`` and
    ``close`` = live transitions. Delivery is at-least-once: clients upsert by ``id``."""

    op: Literal["snapshot", "open", "close"]


def event_out(row: EventRow) -> EventOut:
    return EventOut(**asdict(row))


def event_message_from_row(row: EventRow) -> EventMessage:
    return EventMessage(op="snapshot", **asdict(row))


def event_message_from_notice(notice: EventNotice) -> EventMessage:
    return EventMessage(
        op="close" if notice.op == "close" else "open",
        id=UUID(notice.id),
        type=AnomalyType(notice.type),
        status=AnomalyStatus(notice.status),
        mmsi=notice.mmsi,
        other_mmsi=notice.other_mmsi,
        start_ts=ms_to_datetime(notice.start_ts_ms),
        end_ts=None if notice.end_ts_ms is None else ms_to_datetime(notice.end_ts_ms),
        score=notice.score,
        lat=notice.lat,
        lon=notice.lon,
    )


class EventDetail(EventOut):
    """``GET /events/{id}``: the event plus what the map needs to draw it."""

    geometry: dict[str, object]  # GeoJSON of the stored geometry (point, or line from -> to)
    hex: dict[str, object] | None  # GeoJSON Polygon of the H3 cell (rendezvous only)
    details: dict[str, object]


class VesselOut(BaseModel):
    mmsi: int
    ts: datetime
    lat: float
    lon: float
    sog_kn: float | None
    cog_deg: float | None


class VesselsResponse(BaseModel):
    as_of: datetime | None  # event time of the newest fix anywhere: the replay clock
    vessels: list[VesselOut]
    truncated: bool  # more vessels matched than the response cap
