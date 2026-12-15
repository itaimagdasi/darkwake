"""Map rendezvous detector outputs to :class:`AnomalyEvent` (DESIGN §6.3).

Both halves share one identity: ``RENDEZVOUS:<a>:<b>:<start_ts_ms>`` with ``a < b`` and
``start_ts_ms`` the first tick of the unbroken run, so a redelivered OPEN, a redelivered
CLOSE, or a whole replay converges to the same row (P4). OPEN is an ``INSERT ... ON CONFLICT
DO NOTHING``; CLOSE updates that row.

The geometry is the midpoint of the two vessels: at OPEN where they met, at CLOSE where they
were last seen together. Score (the design leaves it open): the longer the meeting, the
higher, ``min(1, duration / (4 * T_MIN))``, so it starts at 0.25 when OPEN is emitted and
reaches 1 for a four-hour meeting. It is a ranking aid, not a probability.
"""

from darkwake.detectors.rendezvous import (
    DETECTOR_VERSION,
    PairClosed,
    PairOpened,
    RendezvousConfig,
)
from darkwake.domain.events import (
    AnomalyEvent,
    AnomalyStatus,
    AnomalyType,
    JsonValue,
    point_wkt,
)
from darkwake.domain.models import PositionReport


def _thresholds(config: RendezvousConfig) -> dict[str, JsonValue]:
    return {
        "d_km": config.d_km,
        "res": config.res,
        "t_min_ms": config.t_min_ms,
        "tick_ms": config.tick_ms,
        "stale_ms": config.stale_ms,
        "close_stale_ms": config.close_stale_ms,
        "close_factor": config.close_factor,
        "close_ticks": config.close_ticks,
        "candidate_miss_ticks": config.candidate_miss_ticks,
        "use_hysteresis": config.use_hysteresis,
    }


def _midpoint(a: PositionReport, b: PositionReport) -> tuple[float, float]:
    """(lat, lon). A plain mean: the vessels are ~1 km apart, away from the poles/date line."""
    return (a.lat + b.lat) / 2, (a.lon + b.lon) / 2


def rendezvous_score(duration_ms: int, config: RendezvousConfig) -> float:
    return min(1.0, max(0.0, duration_ms / (4 * config.t_min_ms)))


def rendezvous_open_event(opened: PairOpened, config: RendezvousConfig) -> AnomalyEvent:
    lat, lon = _midpoint(opened.a, opened.b)
    return AnomalyEvent(
        type=AnomalyType.RENDEZVOUS,
        status=AnomalyStatus.OPEN,
        mmsi=opened.a.mmsi,
        other_mmsi=opened.b.mmsi,
        start_ts_ms=opened.start_ts_ms,
        score=rendezvous_score(opened.duration_ms, config),
        geom_wkt=point_wkt(lon, lat),
        lat=lat,
        lon=lon,
        detector_version=DETECTOR_VERSION,
        details={
            "opened_tick_ms": opened.tick_ms,
            "distance_km": opened.km,
            "sog_kn": [opened.a.sog_kn, opened.b.sog_kn],
            **_thresholds(config),
        },
    )


def rendezvous_close_event(closed: PairClosed, config: RendezvousConfig) -> AnomalyEvent:
    lat, lon = _midpoint(closed.a, closed.b)
    return AnomalyEvent(
        type=AnomalyType.RENDEZVOUS,
        status=AnomalyStatus.CLOSED,
        mmsi=closed.a.mmsi,
        other_mmsi=closed.b.mmsi,
        start_ts_ms=closed.start_ts_ms,
        end_ts_ms=closed.end_ts_ms,
        score=rendezvous_score(closed.duration_ms, config),
        geom_wkt=point_wkt(lon, lat),
        lat=lat,
        lon=lon,
        detector_version=DETECTOR_VERSION,
        details={
            "duration_min": closed.duration_ms / 60_000,
            "last_distance_km": closed.km,
            "closed_tick_ms": closed.tick_ms,
            "close_reason": closed.reason.value,
            **_thresholds(config),
        },
    )
