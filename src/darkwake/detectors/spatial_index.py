"""Proximity join: which vessel pairs are within ``D`` of each other (DESIGN §6.3).

Two implementations of the same function, so one can be tested against the other:

* ``naive_pairs``: every pair, exact haversine. O(n²). The oracle.
* ``h3_pairs``: bucket by H3 cell, compare only vessels in the same or an adjacent cell,
  then the *same* exact haversine filter. O(n·k), k = average vessels in 7 cells.

H3 is only a candidate generator. It can never add a wrong pair, because every candidate
passes the exact distance test; the one thing it can do wrong is **miss** a pair whose two
vessels fall in cells that are not neighbours. That cannot happen when the distance ``D``
is small against the cell's *minimum* width (two points ``D`` apart then sit in the
same cell or in cells that touch). H3 only publishes *average* edge lengths, and real cells
vary in size, so the margin is not read from a table; it is enforced by the Hypothesis test
(``tests/unit/test_spatial_index.py``). That test also shows the other side: at 500 m,
res 8 already loses pairs and res 9 loses most of them.

Resolution choice, for ``D`` = 500 m:

    res 7  average edge 1.41 km, hexagon area 5.16 km²   chosen: wide margin
    res 8  average edge 0.53 km, hexagon area 0.74 km²   a hair above D: measured to miss pairs

Output is sorted ``(a, b, km)`` with ``a < b``: the order never depends on dict or set
iteration order, so the rendezvous stage stays deterministic (P3).

Contract: one sample per MMSI (the stage keeps ``latest[mmsi]``). Pure: no I/O, no clock.
"""

from collections import defaultdict
from collections.abc import Iterable
from dataclasses import dataclass
from typing import NamedTuple

import h3

from darkwake.domain.geo import haversine_km

RENDEZVOUS_RES = 7
RENDEZVOUS_D_KM = 0.5


@dataclass(frozen=True, slots=True)
class Point:
    """One vessel's latest position."""

    mmsi: int
    lat: float
    lon: float


class Pair(NamedTuple):
    """Two vessels within range. ``a < b`` always."""

    a: int
    b: int
    km: float


def _pair(p: Point, q: Point, d_km: float) -> Pair | None:
    km = haversine_km(p.lat, p.lon, q.lat, q.lon)
    if km > d_km:
        return None
    return Pair(min(p.mmsi, q.mmsi), max(p.mmsi, q.mmsi), km)


def naive_pairs(points: Iterable[Point], d_km: float = RENDEZVOUS_D_KM) -> list[Pair]:
    """All pairs within ``d_km`` by testing every pair. O(n²); the reference answer."""
    pts = list(points)
    found: list[Pair] = []
    for i, p in enumerate(pts):
        for q in pts[i + 1 :]:
            pair = _pair(p, q, d_km)
            if pair is not None:
                found.append(pair)
    found.sort()
    return found


def h3_pairs(
    points: Iterable[Point], d_km: float = RENDEZVOUS_D_KM, res: int = RENDEZVOUS_RES
) -> list[Pair]:
    """All pairs within ``d_km``, candidates from H3 cells. Same result as ``naive_pairs``
    whenever ``res`` is coarse enough for ``d_km`` (see module docstring)."""
    buckets: defaultdict[str, list[Point]] = defaultdict(list)
    for p in points:
        buckets[h3.latlng_to_cell(p.lat, p.lon, res)].append(p)

    found: list[Pair] = []
    for cell, members in buckets.items():
        # Pairs inside the cell.
        for i, p in enumerate(members):
            for q in members[i + 1 :]:
                pair = _pair(p, q, d_km)
                if pair is not None:
                    found.append(pair)
        # Pairs across cells: visit each unordered cell pair once (cell < neighbour), so
        # nothing is compared twice and no pair is reported twice.
        for neighbour in h3.grid_disk(cell, 1):
            if neighbour <= cell:
                continue
            others = buckets.get(neighbour)
            if others is None:
                continue
            for p in members:
                for q in others:
                    pair = _pair(p, q, d_km)
                    if pair is not None:
                        found.append(pair)
    found.sort()
    return found


def cell_boundary(lat: float, lon: float, res: int = RENDEZVOUS_RES) -> list[tuple[float, float]]:
    """The H3 cell containing the point, as a closed ring of ``(lon, lat)`` (GeoJSON order).

    For display: the API hands the ring to the map, so the UI needs no H3 library.
    """
    ring = [(lng, la) for la, lng in h3.cell_to_boundary(h3.latlng_to_cell(lat, lon, res))]
    return [*ring, ring[0]]
