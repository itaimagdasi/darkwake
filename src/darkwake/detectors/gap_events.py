"""Map gap detector outputs to :class:`AnomalyEvent` (DESIGN §6.2).

Both halves share one identity: ``DARK_GAP:<mmsi>:<last_seen_ts_ms>``. OPEN is written with
``INSERT ... ON CONFLICT DO NOTHING`` and CLOSE is an ``UPDATE`` of that row, so a
redelivered OPEN, a redelivered CLOSE, or a whole replay converges to the same row (P4).
The key uses the *last fix before the silence*: event time, so the same on every run.
"""

from darkwake.detectors.gap import DETECTOR_VERSION, GapClosed, GapConfig, GapOpened
from darkwake.domain.events import (
    AnomalyEvent,
    AnomalyStatus,
    AnomalyType,
    JsonValue,
    line_wkt,
    point_wkt,
)


def _thresholds(config: GapConfig) -> dict[str, JsonValue]:
    return {
        "gap_ms": config.gap_ms,
        "track_min_fixes": config.track_min_fixes,
        "track_window_ms": config.track_window_ms,
        "min_sog_kn": config.min_sog_kn,
        "edge_margin_km": config.edge_margin_km,
        "coverage_min": config.coverage_min,
        "use_coverage": config.use_coverage,
    }


def gap_open_event(opened: GapOpened, config: GapConfig) -> AnomalyEvent:
    last = opened.last
    return AnomalyEvent(
        type=AnomalyType.DARK_GAP,
        status=AnomalyStatus.OPEN,
        mmsi=last.mmsi,
        start_ts_ms=last.ts_ms,
        score=opened.score,
        geom_wkt=point_wkt(last.lon, last.lat),
        lat=last.lat,
        lon=last.lon,
        detector_version=DETECTOR_VERSION,
        details={
            "last_sog_kn": last.sog_kn,
            "last_nav_status": int(last.nav_status),
            "coverage_confidence": opened.confidence,
            "deadline_ms": opened.deadline_ms,
            **_thresholds(config),
        },
    )


def gap_close_event(closed: GapClosed, config: GapConfig) -> AnomalyEvent:
    a, b = closed.from_fix, closed.to_fix
    return AnomalyEvent(
        type=AnomalyType.DARK_GAP,
        status=AnomalyStatus.CLOSED,
        mmsi=a.mmsi,
        start_ts_ms=a.ts_ms,
        end_ts_ms=b.ts_ms,
        score=closed.score,
        geom_wkt=line_wkt(a.lon, a.lat, b.lon, b.lat),
        lat=b.lat,
        lon=b.lon,
        detector_version=DETECTOR_VERSION,
        details={
            "duration_min": closed.duration_ms / 60_000,
            "displacement_km": closed.displacement_km,
            "implied_kn": closed.implied_kn,
            "last_sog_kn": a.sog_kn,
            "last_nav_status": int(a.nav_status),
            "coverage_confidence": closed.confidence,
            **_thresholds(config),
        },
    )
