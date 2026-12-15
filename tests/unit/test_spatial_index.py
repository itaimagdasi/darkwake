"""The H3 join must return exactly the brute-force pair set (DESIGN §6.3, step 3)."""

import math
import random

import h3
import pytest
from hypothesis import given, settings
from hypothesis import strategies as st

from darkwake.detectors.spatial_index import (
    RENDEZVOUS_D_KM,
    RENDEZVOUS_RES,
    Pair,
    Point,
    h3_pairs,
    naive_pairs,
)
from darkwake.domain.geo import haversine_km

KM_PER_DEG_LAT = 111.195


def offset(lat: float, lon: float, km: float, bearing: float) -> tuple[float, float]:
    """A point ``km`` away along ``bearing`` (radians). Flat-earth: fine for a test jitter."""
    dlat = km * math.cos(bearing) / KM_PER_DEG_LAT
    dlon = km * math.sin(bearing) / (KM_PER_DEG_LAT * math.cos(math.radians(lat)))
    lon2 = (lon + dlon + 180.0) % 360.0 - 180.0  # wrap over the antimeridian
    return lat + dlat, lon2


def cluster(rng: random.Random, n: int, lat: float, lon: float, radius_km: float) -> list[Point]:
    return [
        Point(mmsi, *offset(lat, lon, rng.uniform(0, radius_km), rng.uniform(0, 2 * math.pi)))
        for mmsi in range(n)
    ]


def pair_set(pairs: list[Pair]) -> set[tuple[int, int]]:
    return {(p.a, p.b) for p in pairs}


# ------------------------------------------------------------------ examples


def test_two_close_vessels_pair_and_a_far_one_does_not() -> None:
    pts = [Point(2, 56.0, 11.0), Point(1, 56.001, 11.0), Point(3, 56.5, 11.0)]
    pairs = h3_pairs(pts)
    assert [(p.a, p.b) for p in pairs] == [(1, 2)]
    assert pairs[0].km == pytest.approx(0.1112, abs=1e-3)


def test_threshold_is_inclusive_and_pairs_are_normalised() -> None:
    a = Point(9, 56.0, 11.0)
    lat, lon = offset(56.0, 11.0, 0.3, 1.0)
    b = Point(4, lat, lon)
    d = haversine_km(a.lat, a.lon, b.lat, b.lon)
    assert h3_pairs([a, b], d_km=d) == naive_pairs([a, b], d_km=d) == [Pair(4, 9, d)]
    assert h3_pairs([a, b], d_km=d - 1e-9) == []


def test_empty_and_single() -> None:
    assert h3_pairs([]) == [] == naive_pairs([])
    assert h3_pairs([Point(1, 56.0, 11.0)]) == []


def test_output_is_sorted_whatever_the_input_order() -> None:
    pts = cluster(random.Random(3), 60, 55.7, 12.6, 0.4)
    shuffled = pts[:]
    random.Random(4).shuffle(shuffled)
    assert h3_pairs(pts) == h3_pairs(shuffled)
    assert h3_pairs(pts) == sorted(h3_pairs(pts))


def test_a_cell_pair_is_not_compared_twice() -> None:
    # Two vessels in different, adjacent cells must be reported once, not once per side.
    cell = h3.latlng_to_cell(56.0, 11.0, RENDEZVOUS_RES)
    neighbour = next(iter(h3.grid_ring(cell, 1)))
    (la, lo), (lb, lb_lon) = h3.cell_to_latlng(cell), h3.cell_to_latlng(neighbour)
    mid = ((la + lb) / 2, (lo + lb_lon) / 2)
    pts = [Point(1, la, lo), Point(2, *mid), Point(3, lb, lb_lon)]
    assert h3_pairs(pts, d_km=5.0) == naive_pairs(pts, d_km=5.0)


# ------------------------------------------------------------------ properties

lats = st.floats(min_value=-80.0, max_value=80.0, allow_nan=False)
lons = st.floats(min_value=-180.0, max_value=180.0, allow_nan=False)


@st.composite
def clustered_points(draw: st.DrawFn) -> list[Point]:
    """A few clusters of 1-30 vessels with radii around ``D``, so many pairs sit near the
    threshold and many straddle a cell edge. Centres anywhere: poles, antimeridian."""
    rng = random.Random(draw(st.integers(0, 2**32)))
    points: list[Point] = []
    for _ in range(draw(st.integers(1, 4))):
        n = draw(st.integers(1, 30))
        radius = draw(st.floats(0.05, 2.0))
        for p in cluster(rng, n, draw(lats), draw(lons), radius):
            points.append(Point(len(points), p.lat, p.lon))
    return points


@settings(max_examples=300, deadline=None)
@given(points=clustered_points())
def test_h3_join_equals_brute_force_on_clustered_points(points: list[Point]) -> None:
    assert h3_pairs(points) == naive_pairs(points)


@settings(max_examples=100, deadline=None)
@given(points=clustered_points(), d_km=st.floats(0.05, 1.0))
def test_equivalence_holds_for_any_threshold_the_resolution_covers(
    points: list[Point], d_km: float
) -> None:
    assert h3_pairs(points, d_km=d_km) == naive_pairs(points, d_km=d_km)


@settings(max_examples=100, deadline=None)
@given(
    cells=st.lists(st.integers(0, 11), min_size=1, max_size=3),
    seed=st.integers(0, 2**32),
)
def test_equivalence_around_the_twelve_pentagons(cells: list[int], seed: int) -> None:
    """Pentagons have five neighbours, not six: the easiest place for ``grid_disk`` to
    surprise us. Vessels packed around each pentagon's centre."""
    rng = random.Random(seed)
    pentagons = sorted(h3.get_pentagons(RENDEZVOUS_RES))
    points: list[Point] = []
    for index in cells:
        lat, lon = h3.cell_to_latlng(pentagons[index])
        points += [
            Point(len(points) + p.mmsi, p.lat, p.lon) for p in cluster(rng, 25, lat, lon, 1.5)
        ]
    assert h3_pairs(points) == naive_pairs(points)


# --------------------------------------------------------- why res 7, not finer


def count_missed(res: int, trials: int) -> int:
    rng = random.Random(1)
    missed = 0
    for _ in range(trials):
        lat, lon = rng.uniform(54.5, 57.8), rng.uniform(8.0, 13.0)
        pts = cluster(rng, 40, lat, lon, 0.6)
        missed += naive_pairs(pts) != h3_pairs(pts, res=res)
    return missed


def test_res_7_never_misses_a_pair() -> None:
    assert count_missed(RENDEZVOUS_RES, trials=300) == 0


@pytest.mark.parametrize("res", [8, 9])
def test_finer_resolutions_lose_pairs_at_500_m(res: int) -> None:
    """The reason RES is 7: at 500 m, res 8 (average edge 0.53 km) is already too fine."""
    assert RENDEZVOUS_D_KM == 0.5
    assert count_missed(res, trials=300) > 0
