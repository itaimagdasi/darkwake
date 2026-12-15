"""Wire format for stream entries (DESIGN §3.2, D7).

Each entry has one field ``d`` holding compact JSON (orjson): readable in ``redis-cli``,
and one field per entry keeps XADD cheap. Every payload carries a schema version ``v``,
so a consumer can refuse a format it doesn't understand instead of misreading it.

Short keys keep entries small: at ~16 M messages a day, every byte is ~16 MB of Redis RAM.
"""

from dataclasses import dataclass
from typing import Any

import orjson

from darkwake.domain.events import AnomalyEvent, AnomalyStatus
from darkwake.domain.models import NavStatus, PositionReport, ShipCategory

SCHEMA_VERSION = 1
PAYLOAD_FIELD = "d"


class UnsupportedPayloadError(ValueError):
    """A payload whose version or type this code does not understand."""


def encode_position(report: PositionReport, ingest_ms: int) -> bytes:
    """``ingest_ms`` is wall-clock time at ingest, used only for end-to-end latency metrics."""
    return orjson.dumps(
        {
            "v": SCHEMA_VERSION,
            "type": "pos",
            "mmsi": report.mmsi,
            "ts": report.ts_ms,
            "lat": report.lat,
            "lon": report.lon,
            "sog": report.sog_kn,
            "cog": report.cog_deg,
            "hdg": report.heading_deg,
            "nav": int(report.nav_status),
            "ship": report.ship_category.value,
            "src": report.source,
            "ingest_ms": ingest_ms,
        }
    )


def decode_position(payload: bytes) -> tuple[PositionReport, int]:
    """Inverse of :func:`encode_position`: returns the report and its ``ingest_ms``."""
    return _position_from(orjson.loads(payload))


def _position_from(data: dict[str, Any]) -> tuple[PositionReport, int]:
    if data.get("v") != SCHEMA_VERSION or data.get("type") != "pos":
        raise UnsupportedPayloadError(f"v={data.get('v')!r} type={data.get('type')!r}")
    report = PositionReport(
        mmsi=data["mmsi"],
        ts_ms=data["ts"],
        lat=data["lat"],
        lon=data["lon"],
        sog_kn=data["sog"],
        cog_deg=data["cog"],
        heading_deg=data["hdg"],
        nav_status=NavStatus(data["nav"]),
        ship_category=ShipCategory(data["ship"]),
        source=data["src"],
    )
    return report, int(data["ingest_ms"])


@dataclass(frozen=True, slots=True)
class Watermark:
    """A heartbeat: the ingestor has reached event time ``ts_ms`` (DESIGN §3.4)."""

    ts_ms: int


def encode_watermark(ts_ms: int) -> bytes:
    return orjson.dumps({"v": SCHEMA_VERSION, "type": "wm", "ts": ts_ms})


def decode_message(payload: bytes) -> tuple[PositionReport, int] | Watermark:
    """Decode either kind of entry that a shard stream carries."""
    data: dict[str, Any] = orjson.loads(payload)
    if data.get("v") == SCHEMA_VERSION and data.get("type") == "wm":
        return Watermark(ts_ms=int(data["ts"]))
    return _position_from(data)  # raises UnsupportedPayloadError on anything else


# ------------------------------------------------------------------ events (DESIGN §3.2)


@dataclass(frozen=True, slots=True)
class EventNotice:
    """What the live feed needs to know about an event: enough to draw it, not its evidence."""

    op: str  # "open" | "close"
    id: str
    key: str
    type: str
    status: str
    mmsi: int
    other_mmsi: int | None
    start_ts_ms: int
    end_ts_ms: int | None
    score: float
    lat: float
    lon: float


def encode_event(event: AnomalyEvent) -> bytes:
    """Notice for an event in its current state; ``op`` follows from the status.

    Deterministic bytes (P3): the same event always encodes identically, so a re-publish
    after a crash is indistinguishable from the first, and a consumer can dedupe on ``id``.
    """
    return orjson.dumps(
        {
            "v": SCHEMA_VERSION,
            "type": "event",
            "op": "close" if event.status is AnomalyStatus.CLOSED else "open",
            "id": str(event.id),
            "key": event.key,
            "etype": event.type.value,
            "status": event.status.value,
            "mmsi": event.mmsi,
            "other": event.other_mmsi,
            "start": event.start_ts_ms,
            "end": event.end_ts_ms,
            "score": event.score,
            "lat": event.lat,
            "lon": event.lon,
        }
    )


def decode_event(payload: bytes) -> EventNotice:
    data: dict[str, Any] = orjson.loads(payload)
    if data.get("v") != SCHEMA_VERSION or data.get("type") != "event":
        raise UnsupportedPayloadError(f"v={data.get('v')!r} type={data.get('type')!r}")
    return EventNotice(
        op=data["op"],
        id=data["id"],
        key=data["key"],
        type=data["etype"],
        status=data["status"],
        mmsi=data["mmsi"],
        other_mmsi=data["other"],
        start_ts_ms=data["start"],
        end_ts_ms=data["end"],
        score=data["score"],
        lat=data["lat"],
        lon=data["lon"],
    )


# ------------------------------------------------------------------ positions.slow (DESIGN §3.2)


@dataclass(frozen=True, slots=True)
class ShardWatermark:
    """A tracker's claim on ``positions.slow``: shard ``shard`` has sent every slow sample
    with event time ``<= ts_ms`` (its ``W_k``, §3.4). Always follows the samples it covers."""

    shard: int
    ts_ms: int


def encode_slow_sample(report: PositionReport) -> bytes:
    """A slow vessel's fix, repartitioned for the rendezvous stage.

    Same fields as a ``pos`` message minus ``ingest_ms`` (latency is measured at the
    trackers), under its own ``type`` so a shard consumer can never mistake one for the other.
    """
    return orjson.dumps(
        {
            "v": SCHEMA_VERSION,
            "type": "slow",
            "mmsi": report.mmsi,
            "ts": report.ts_ms,
            "lat": report.lat,
            "lon": report.lon,
            "sog": report.sog_kn,
            "cog": report.cog_deg,
            "hdg": report.heading_deg,
            "nav": int(report.nav_status),
            "ship": report.ship_category.value,
            "src": report.source,
        }
    )


def encode_shard_watermark(shard: int, ts_ms: int) -> bytes:
    return orjson.dumps({"v": SCHEMA_VERSION, "type": "wm", "shard": shard, "ts": ts_ms})


def decode_slow_message(payload: bytes) -> PositionReport | ShardWatermark:
    """Decode either kind of entry that ``positions.slow`` carries."""
    data: dict[str, Any] = orjson.loads(payload)
    if data.get("v") == SCHEMA_VERSION and data.get("type") == "wm" and "shard" in data:
        return ShardWatermark(shard=int(data["shard"]), ts_ms=int(data["ts"]))
    if data.get("v") == SCHEMA_VERSION and data.get("type") == "slow":
        return _position_from(data | {"type": "pos", "ingest_ms": 0})[0]
    raise UnsupportedPayloadError(f"v={data.get('v')!r} type={data.get('type')!r}")
