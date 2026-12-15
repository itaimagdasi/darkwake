"""Anomaly events and their deterministic identity (DESIGN §5.1, P3).

An event's identity is a function of *data only*, never of a clock, a counter or a
random number: the same input must give byte-identical events on every replay.

    event_key = "TYPE:mmsi[:other_mmsi]:start_ts_ms"        e.g. DARK_GAP:219000123:1717243200000
    id        = uuid5(NAMESPACE, event_key)

The key is the idempotency key (``UNIQUE`` in Postgres). The uuid is derived from it so
the primary key is also reproducible: two workers, or two replays, that see the same
anomaly compute the same id without talking to each other.

Pure: no I/O, no clock.
"""

import uuid
from dataclasses import dataclass, field
from enum import StrEnum
from typing import Final

# Fixed forever. Changing it renames every event id, so it is a constant, not a setting.
# (Itself derived from a DNS-style name, so the origin of the value is auditable.)
EVENT_NAMESPACE: Final = uuid.uuid5(uuid.NAMESPACE_DNS, "events.darkwake.invalid")

type JsonValue = str | int | float | bool | list[JsonValue] | dict[str, JsonValue] | None


class AnomalyType(StrEnum):
    DARK_GAP = "DARK_GAP"
    TELEPORT = "TELEPORT"
    RENDEZVOUS = "RENDEZVOUS"


class AnomalyStatus(StrEnum):
    OPEN = "OPEN"
    CLOSED = "CLOSED"


def event_key(
    type_: AnomalyType, mmsi: int, start_ts_ms: int, other_mmsi: int | None = None
) -> str:
    """The idempotency key. For a pair the MMSIs are ordered, so (a, b) == (b, a)."""
    if other_mmsi is None:
        if type_ is AnomalyType.RENDEZVOUS:
            raise ValueError("RENDEZVOUS needs two vessels")
        return f"{type_.value}:{mmsi}:{start_ts_ms}"
    if type_ is not AnomalyType.RENDEZVOUS:
        raise ValueError(f"{type_.value} involves a single vessel")
    if mmsi == other_mmsi:
        raise ValueError("a vessel cannot rendezvous with itself")
    low, high = sorted((mmsi, other_mmsi))
    return f"{type_.value}:{low}:{high}:{start_ts_ms}"


def event_id(key: str) -> uuid.UUID:
    return uuid.uuid5(EVENT_NAMESPACE, key)


@dataclass(frozen=True, slots=True)
class AnomalyEvent:
    """One anomaly, open or closed. ``key`` and ``id`` are derived, never supplied."""

    type: AnomalyType
    status: AnomalyStatus
    mmsi: int
    start_ts_ms: int
    score: float
    geom_wkt: str  # WGS84 point, or the line from -> to; ``lon lat`` order
    lat: float  # a representative point, for the live-push payload
    lon: float
    detector_version: str
    details: dict[str, JsonValue] = field(default_factory=dict)
    other_mmsi: int | None = None  # RENDEZVOUS only
    end_ts_ms: int | None = None

    def __post_init__(self) -> None:
        if not 0.0 <= self.score <= 1.0:
            raise ValueError(f"score must be in [0, 1], got {self.score}")
        if self.status is AnomalyStatus.CLOSED and self.end_ts_ms is None:
            raise ValueError("a CLOSED event needs end_ts_ms")
        if self.end_ts_ms is not None and self.end_ts_ms < self.start_ts_ms:
            raise ValueError("end_ts_ms precedes start_ts_ms")
        if self.other_mmsi is not None and self.other_mmsi < self.mmsi:
            # Callers normalise the pair; keep that in one place so the key matches the row.
            raise ValueError("other_mmsi must be greater than mmsi")
        event_key(self.type, self.mmsi, self.start_ts_ms, self.other_mmsi)  # validates shape

    @property
    def key(self) -> str:
        return event_key(self.type, self.mmsi, self.start_ts_ms, self.other_mmsi)

    @property
    def id(self) -> uuid.UUID:
        return event_id(self.key)


def line_wkt(lon1: float, lat1: float, lon2: float, lat2: float) -> str:
    return f"LINESTRING({lon1!r} {lat1!r}, {lon2!r} {lat2!r})"


def point_wkt(lon: float, lat: float) -> str:
    return f"POINT({lon!r} {lat!r})"
