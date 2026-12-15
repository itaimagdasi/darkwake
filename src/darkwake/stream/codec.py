"""Wire format for stream entries (DESIGN §3.2, D7).

Each entry has one field ``d`` holding compact JSON (orjson): readable in ``redis-cli``,
and one field per entry keeps XADD cheap. Every payload carries a schema version ``v``,
so a consumer can refuse a format it doesn't understand instead of misreading it.

Short keys keep entries small: at ~16 M messages a day, every byte is ~16 MB of Redis RAM.
"""

from dataclasses import dataclass
from typing import Any

import orjson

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
