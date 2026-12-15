"""Map a confirmed :class:`Teleport` to an :class:`AnomalyEvent` (DESIGN §6.1).

A teleport is instantaneous, so it is written already ``CLOSED`` (start == end). The event
starts at the first fix *at the new place*, which is event time and therefore the same on
every replay. Thresholds go into ``details`` so an evaluation knows what produced it.
"""

from darkwake.detectors.spoof import DETECTOR_VERSION, SpoofConfig, Teleport
from darkwake.domain.events import AnomalyEvent, AnomalyStatus, AnomalyType, line_wkt


def teleport_event(teleport: Teleport, config: SpoofConfig) -> AnomalyEvent:
    a, b = teleport.from_fix, teleport.to_fix
    return AnomalyEvent(
        type=AnomalyType.TELEPORT,
        status=AnomalyStatus.CLOSED,
        mmsi=b.mmsi,
        start_ts_ms=b.ts_ms,
        end_ts_ms=b.ts_ms,
        score=teleport.score,
        geom_wkt=line_wkt(a.lon, a.lat, b.lon, b.lat),
        lat=b.lat,
        lon=b.lon,
        detector_version=DETECTOR_VERSION,
        details={
            "from_ts_ms": a.ts_ms,
            "from_lat": a.lat,
            "from_lon": a.lon,
            "distance_km": teleport.jump.distance_km,
            "implied_kn": teleport.jump.implied_kn,
            "vmax_kn": teleport.jump.vmax_kn,
            "held_fixes": teleport.held_fixes,
            "min_jump_km": config.min_jump_km,
            "confirmation": config.confirmation,
            "confirm_max_fixes": config.confirm_max_fixes,
        },
    )
