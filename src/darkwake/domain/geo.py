"""Great-circle geometry. Pure maths, no I/O."""

import math

EARTH_RADIUS_KM = 6371.0088  # IUGG mean radius
KM_PER_NM = 1.852  # one nautical mile, exactly


def haversine_km(lat1: float, lon1: float, lat2: float, lon2: float) -> float:
    """Great-circle distance in kilometres.

    Haversine rather than the spherical law of cosines: it stays accurate for the tiny
    distances (metres) that GPS-noise checks care about. The sphere-vs-ellipsoid error
    (up to ~0.5%) is far below every threshold that uses this.
    """
    p1 = math.radians(lat1)
    p2 = math.radians(lat2)
    a = (
        math.sin((p2 - p1) / 2) ** 2
        + math.cos(p1) * math.cos(p2) * math.sin(math.radians(lon2 - lon1) / 2) ** 2
    )
    return 2 * EARTH_RADIUS_KM * math.asin(min(1.0, math.sqrt(a)))


def implied_speed_kn(distance_km: float, dt_ms: int) -> float:
    """Speed needed to cover ``distance_km`` in ``dt_ms``. ``dt_ms`` must be positive."""
    if dt_ms <= 0:
        raise ValueError(f"dt_ms must be > 0, got {dt_ms}")
    return distance_km / KM_PER_NM / (dt_ms / 3_600_000)
