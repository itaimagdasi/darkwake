import pytest
from hypothesis import given
from hypothesis import strategies as st

from darkwake.domain.geo import haversine_km, implied_speed_kn

lats = st.floats(-90, 90)
lons = st.floats(-180, 180)


@pytest.mark.parametrize(
    ("lat1", "lon1", "lat2", "lon2", "km"),
    [
        (0.0, 0.0, 0.0, 1.0, 111.195),
        (0.0, 0.0, 1.0, 0.0, 111.195),
        (57.0, 10.0, 57.0, 10.0, 0.0),
        (55.6761, 12.5683, 57.7089, 11.9746, 229.0),  # Copenhagen - Gothenburg
    ],
)
def test_known_distances(lat1: float, lon1: float, lat2: float, lon2: float, km: float) -> None:
    assert haversine_km(lat1, lon1, lat2, lon2) == pytest.approx(km, rel=0.01, abs=1e-9)


@given(lats, lons, lats, lons)
def test_symmetric_and_non_negative(a: float, b: float, c: float, d: float) -> None:
    assert haversine_km(a, b, c, d) == pytest.approx(haversine_km(c, d, a, b))
    assert haversine_km(a, b, c, d) >= 0


def test_implied_speed() -> None:
    assert implied_speed_kn(18.52, 3_600_000) == pytest.approx(10.0)  # 10 nm in 1 h
    with pytest.raises(ValueError, match="dt_ms"):
        implied_speed_kn(1.0, 0)
