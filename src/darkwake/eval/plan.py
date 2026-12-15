"""Where to plant anomalies in a clean replay (DESIGN §8). Pure and seeded.

Two steps. :func:`build_timelines` condenses the clean replay into one compact timeline per
vessel (arrays, not objects: 2 M fixes fit in well under 100 MB). :func:`plan_injections`
then picks vessels and times, from a seeded RNG over a *sorted* candidate list, so the same
replay and seed always give the same plan (P3).

Every target is placed where the detector is *meant* to fire, so that a miss is the
detector's fault and not the injection's. The eligibility rules of §6.2 are applied here
with margin (a vessel at 4 kn is "moving", the detector wants 2). One vessel carries at most
one injection, so a measured outcome has one cause.

* **Gap:** delete every fix of a moving, established vessel for 35-180 min. Truth starts at
  its last fix before the cut and ends at its first fix after it.
* **Teleport:** shift every fix of a moving vessel from one fix on by 20-200 km.
* **Glitch (decoy):** shift *one* fix by 30-100 km. The detector must not alert.
* **Rendezvous:** a synthetic vessel B (MMSI from a reserved range) sails in to 200-400 m of
  an anchored vessel A, stays 70-180 min and leaves. Decoys: a stay shorter than ``T_MIN``,
  and a stay at 700 m (outside ``D``).

What is planted is a fix-level edit (delete / shift) or a list of synthetic fixes; turning
that into CSV rows is the shell's job (``eval.inject``).
"""

import math
import random
from array import array
from bisect import bisect_left, bisect_right
from collections.abc import Iterable
from dataclasses import dataclass, field
from typing import Final

from darkwake.detectors.gap import BBox
from darkwake.domain.events import AnomalyType, JsonValue
from darkwake.domain.geo import EARTH_RADIUS_KM, KM_PER_NM, haversine_km, implied_speed_kn
from darkwake.domain.models import NavStatus, PositionReport, ShipCategory
from darkwake.eval.truth import (
    DECOY_GLITCH,
    DECOY_SHORT_STAY,
    DECOY_WIDE_STAY,
    GroundTruth,
    TruthItem,
)
from darkwake.tracking.slow import EXCLUDED_CATEGORIES

MIN_MS: Final = 60_000
HOUR_MS: Final = 3_600_000
KM_PER_DEG_LAT: Final = EARTH_RADIUS_KM * math.pi / 180
NOT_UNDERWAY: Final = frozenset({NavStatus.AT_ANCHOR, NavStatus.MOORED})
SYNTH_SOURCE: Final = "eval"


@dataclass(frozen=True, slots=True)
class InjectConfig:
    gaps: int = 20
    teleports: int = 20
    glitches: int = 20  # decoys
    rendezvous: int = 10
    short_stays: int = 5  # decoys: leave before T_MIN
    wide_stays: int = 5  # decoys: stay at 700 m, outside D
    gap_minutes: tuple[int, int] = (35, 180)
    teleport_km: tuple[float, float] = (20.0, 200.0)
    glitch_km: tuple[float, float] = (30.0, 100.0)
    stay_minutes: tuple[int, int] = (70, 180)
    short_stay_minutes: tuple[int, int] = (20, 45)
    stay_offset_m: tuple[float, float] = (200.0, 400.0)
    wide_offset_m: float = 700.0
    approach_km: float = 4.0
    approach_minutes: int = 15
    depart_minutes: int = 20
    fix_step_s: int = 30  # reporting interval of the synthetic vessel
    # Eligibility, stricter than the detectors' own so a miss is not the injection's fault.
    min_sog_kn: float = 4.0
    track_min_fixes: int = 12
    edge_margin_km: float = 15.0
    max_fix_interval_s: int = 120
    host_max_sog_kn: float = 2.0
    host_max_interval_s: int = 240
    bbox: BBox | None = None
    fake_mmsi_base: int = 299_000_000
    trials: int = 40  # random placements tried per vessel before giving up on it


@dataclass(slots=True)
class Timeline:
    """One vessel's fixes, de-duplicated by second, in event-time order. Read-only by use."""

    mmsi: int
    category: ShipCategory = ShipCategory.UNDEFINED
    ts: array[int] = field(default_factory=lambda: array("q"))  # epoch ms
    lat: array[float] = field(default_factory=lambda: array("d"))
    lon: array[float] = field(default_factory=lambda: array("d"))
    sog: array[float] = field(default_factory=lambda: array("f"))  # NaN = unknown
    nav: array[int] = field(default_factory=lambda: array("b"))

    def __len__(self) -> int:
        return len(self.ts)

    def add(self, r: PositionReport) -> None:
        if self.ts and r.ts_ms < self.ts[-1]:
            raise ValueError("timelines need a time-ordered input (DMA files are, §2)")
        if self.ts and r.ts_ms == self.ts[-1]:
            return  # a duplicate or variant copy of the same second
        self.category = r.ship_category
        self.ts.append(r.ts_ms)
        self.lat.append(r.lat)
        self.lon.append(r.lon)
        self.sog.append(math.nan if r.sog_kn is None else r.sog_kn)
        self.nav.append(int(r.nav_status))


def build_timelines(reports: Iterable[PositionReport]) -> dict[int, Timeline]:
    out: dict[int, Timeline] = {}
    for r in reports:
        tl = out.get(r.mmsi)
        if tl is None:
            tl = out[r.mmsi] = Timeline(r.mmsi)
        tl.add(r)
    return out


def destination(lat: float, lon: float, bearing_deg: float, km: float) -> tuple[float, float]:
    """The point ``km`` from (lat, lon) along a great circle at ``bearing_deg``."""
    d = km / EARTH_RADIUS_KM
    b = math.radians(bearing_deg)
    p1, l1 = math.radians(lat), math.radians(lon)
    p2 = math.asin(math.sin(p1) * math.cos(d) + math.cos(p1) * math.sin(d) * math.cos(b))
    l2 = l1 + math.atan2(
        math.sin(b) * math.sin(d) * math.cos(p1), math.cos(d) - math.sin(p1) * math.sin(p2)
    )
    return math.degrees(p2), (math.degrees(l2) + 540.0) % 360.0 - 180.0


# ---------------------------------------------------------------------- what is planted


@dataclass(frozen=True, slots=True)
class GapCut:
    mmsi: int
    last_ts_ms: int  # last fix kept before the silence
    resume_ts_ms: int  # first fix kept after it; fixes strictly between are deleted


@dataclass(frozen=True, slots=True)
class Shift:
    """A constant offset (degrees) on a vessel's fixes: from ``at_ms`` on, or only at it."""

    mmsi: int
    at_ms: int
    dlat: float
    dlon: float
    km: float
    single: bool  # True = a glitch (only the fix at ``at_ms``)


@dataclass(frozen=True, slots=True)
class Stay:
    host: int
    b: int
    start_ms: int
    end_ms: int
    offset_m: float
    decoy: str | None


@dataclass(frozen=True, slots=True)
class Plan:
    seed: int
    cuts: tuple[GapCut, ...]
    shifts: tuple[Shift, ...]  # teleports and glitches
    stays: tuple[Stay, ...]
    synthetic: tuple[PositionReport, ...]  # vessel B's fixes, sorted by time
    requested: dict[str, int]
    placed: dict[str, int]

    def truth(self, meta: dict[str, JsonValue] | None = None) -> GroundTruth:
        items: list[TruthItem] = []
        for c in self.cuts:
            items.append(
                TruthItem(
                    AnomalyType.DARK_GAP, c.mmsi, c.last_ts_ms, c.resume_ts_ms, subject=c.mmsi
                )
            )
        for s in self.shifts:
            items.append(
                TruthItem(
                    AnomalyType.TELEPORT,
                    s.mmsi,
                    s.at_ms,
                    s.at_ms,
                    subject=s.mmsi,
                    decoy=DECOY_GLITCH if s.single else None,
                )
            )
        for st in self.stays:
            low, high = sorted((st.host, st.b))
            items.append(
                TruthItem(
                    AnomalyType.RENDEZVOUS,
                    low,
                    st.start_ms,
                    st.end_ms,
                    subject=st.b,
                    other_mmsi=high,
                    decoy=st.decoy,
                )
            )
        full_meta: dict[str, JsonValue] = {
            "requested": dict(self.requested),
            "placed": dict(self.placed),
        }
        full_meta.update(meta or {})
        return GroundTruth(self.seed, tuple(items), full_meta)


# ---------------------------------------------------------------------- planning


def _count_between(tl: Timeline, lo_ms: int, hi_ms: int) -> int:
    return bisect_right(tl.ts, hi_ms) - bisect_left(tl.ts, lo_ms)


def _moving(tl: Timeline, i: int, cfg: InjectConfig) -> bool:
    s = tl.sog[i]
    return (not math.isnan(s)) and s >= cfg.min_sog_kn and tl.nav[i] not in NOT_UNDERWAY


def _established(tl: Timeline, i: int, cfg: InjectConfig) -> bool:
    return _count_between(tl, tl.ts[i] - HOUR_MS, tl.ts[i]) >= cfg.track_min_fixes


def _near_edge(tl: Timeline, i: int, cfg: InjectConfig) -> bool:
    return cfg.bbox is not None and cfg.bbox.edge_distance_km(tl.lat[i], tl.lon[i]) < (
        cfg.edge_margin_km
    )


def _steady(tl: Timeline, i: int, cfg: InjectConfig) -> bool:
    """Fixes ``i-1 .. i+2`` all within the reporting limit and the vessel moving: a jump at
    ``i`` is then far above any speed limit and the next fix can confirm it."""
    if i < 1 or i + 2 >= len(tl):
        return False
    limit = cfg.max_fix_interval_s * 1000
    return (
        all(tl.ts[k + 1] - tl.ts[k] <= limit for k in range(i - 1, i + 2))
        and _moving(tl, i - 1, cfg)
        and _moving(tl, i, cfg)
        and _established(tl, i, cfg)
        and not _near_edge(tl, i, cfg)
    )


def _plan_gap(tl: Timeline, cfg: InjectConfig, rng: random.Random) -> GapCut | None:
    n = len(tl)
    for _ in range(cfg.trials):
        i = rng.randrange(n)
        if not (_moving(tl, i, cfg) and _established(tl, i, cfg) and not _near_edge(tl, i, cfg)):
            continue
        delta_ms = rng.randint(*cfg.gap_minutes) * MIN_MS
        j = bisect_left(tl.ts, tl.ts[i] + delta_ms)
        if j >= n:
            continue
        km = haversine_km(tl.lat[i], tl.lon[i], tl.lat[j], tl.lon[j])
        # The cut must not itself look like a teleport on reappearance.
        if implied_speed_kn(km, tl.ts[j] - tl.ts[i]) > 35.0:
            continue
        return GapCut(tl.mmsi, tl.ts[i], tl.ts[j])
    return None


def _plan_shift(
    tl: Timeline, cfg: InjectConfig, rng: random.Random, km_range: tuple[float, float], single: bool
) -> Shift | None:
    n = len(tl)
    for _ in range(cfg.trials):
        i = rng.randrange(1, max(2, n - 2))
        if not _steady(tl, i, cfg):
            continue
        km = rng.uniform(*km_range)
        bearing = rng.uniform(0.0, 360.0)
        lat2, lon2 = destination(tl.lat[i], tl.lon[i], bearing, km)
        dlat, dlon = lat2 - tl.lat[i], lon2 - tl.lon[i]
        lo, hi = (i, i + 1) if single else (i, n)
        if not all(
            abs(tl.lat[k] + dlat) <= 85.0 and abs(tl.lon[k] + dlon) <= 179.0 for k in range(lo, hi)
        ):
            continue
        return Shift(tl.mmsi, tl.ts[i], dlat, dlon, km, single)
    return None


def _slow_runs(tl: Timeline, cfg: InjectConfig) -> list[tuple[int, int]]:
    """(first_ts, last_ts) of maximal runs at anchor, slow, and reporting often enough that
    the stage's 5 min staleness never drops the host."""
    runs: list[tuple[int, int]] = []
    start: int | None = None
    prev = 0
    limit = cfg.host_max_interval_s * 1000
    for k in range(len(tl)):
        s = tl.sog[k]
        ok = tl.nav[k] == NavStatus.AT_ANCHOR and (not math.isnan(s)) and s <= cfg.host_max_sog_kn
        if ok and start is not None and tl.ts[k] - prev > limit:
            runs.append((start, prev))
            start = None
        if ok and start is None:
            start = tl.ts[k]
        elif not ok and start is not None:
            runs.append((start, prev))
            start = None
        prev = tl.ts[k]
    if start is not None:
        runs.append((start, prev))
    return runs


def _host_position(tl: Timeline, ts_ms: int) -> tuple[float, float]:
    i = max(0, bisect_right(tl.ts, ts_ms) - 1)
    return tl.lat[i], tl.lon[i]


def _synthetic_b(
    host: Timeline,
    b: int,
    start_ms: int,
    end_ms: int,
    offset_km: float,
    bearing: float,
    cfg: InjectConfig,
) -> list[PositionReport]:
    """B sails in from ``approach_km`` out, holds ``offset_km`` off A, then leaves."""
    step = cfg.fix_step_s * 1000
    out: list[PositionReport] = []

    def fix(ts: int, lat: float, lon: float, sog: float, nav: NavStatus) -> None:
        out.append(
            PositionReport(
                mmsi=b,
                ts_ms=ts,
                lat=lat,
                lon=lon,
                sog_kn=round(sog, 1),
                cog_deg=(bearing + 180.0) % 360.0 if sog > 3.0 else 0.0,
                nav_status=nav,
                ship_category=ShipCategory.CARGO,
                source=SYNTH_SOURCE,
            )
        )

    # Approach: a straight line from approach_km out to the stay point, ending at start_ms.
    a_ms = cfg.approach_minutes * MIN_MS
    hlat, hlon = _host_position(host, start_ms)
    stay_lat, stay_lon = destination(hlat, hlon, bearing, offset_km)
    approach_kn = cfg.approach_km / KM_PER_NM / (cfg.approach_minutes / 60)
    for ts in range(start_ms - a_ms, start_ms, step):
        left = (start_ms - ts) / a_ms  # 1 at the start of the approach, 0 on arrival
        lat, lon = destination(stay_lat, stay_lon, bearing, cfg.approach_km * left)
        fix(ts, lat, lon, approach_kn, NavStatus.UNDER_WAY_USING_ENGINE)
    # Stay: held at a fixed offset from where A is at that moment, slow, at anchor.
    for ts in range(start_ms, end_ms + 1, step):
        hlat, hlon = _host_position(host, ts)
        lat, lon = destination(hlat, hlon, bearing, offset_km)
        fix(ts, lat, lon, 0.3, NavStatus.AT_ANCHOR)
    # Departure: straight out at 12 kn.
    kn = 12.0
    for ts in range(end_ms + step, end_ms + cfg.depart_minutes * MIN_MS + 1, step):
        out_km = kn * KM_PER_NM * (ts - end_ms) / HOUR_MS
        lat, lon = destination(stay_lat, stay_lon, bearing, offset_km + out_km)
        fix(ts, lat, lon, kn, NavStatus.UNDER_WAY_USING_ENGINE)
    return out


def plan_injections(timelines: dict[int, Timeline], cfg: InjectConfig, seed: int) -> Plan:
    rng = random.Random(seed)
    clash = [m for m in timelines if m >= cfg.fake_mmsi_base and m < cfg.fake_mmsi_base + 100_000]
    if clash:
        raise ValueError(f"real MMSIs inside the reserved synthetic range: {clash[:3]}")
    vessels = sorted(timelines)
    used: set[int] = set()

    def candidates() -> list[int]:
        pool = [m for m in vessels if m not in used]
        rng.shuffle(pool)
        return pool

    # Rendezvous first: anchored hosts are the scarce resource.
    stays: list[Stay] = []
    synthetic: list[PositionReport] = []
    kinds: list[tuple[str | None, int]] = [
        (None, cfg.rendezvous),
        (DECOY_SHORT_STAY, cfg.short_stays),
        (DECOY_WIDE_STAY, cfg.wide_stays),
    ]
    pool = candidates()
    next_b = cfg.fake_mmsi_base
    for decoy, want in kinds:
        placed = 0
        while placed < want and pool:
            host_mmsi = pool.pop()
            host = timelines[host_mmsi]
            if host.category in EXCLUDED_CATEGORIES or host_mmsi in used:
                continue
            lo, hi = cfg.short_stay_minutes if decoy == DECOY_SHORT_STAY else cfg.stay_minutes
            for first, last in _slow_runs(host, cfg):
                dur = rng.randint(lo, hi) * MIN_MS
                margin = (cfg.approach_minutes + 5) * MIN_MS
                latest_start = last - dur - 5 * MIN_MS
                earliest_start = first + margin
                if latest_start < earliest_start:
                    continue
                start = (rng.randint(earliest_start, latest_start) // 1000) * 1000
                offset_m = (
                    cfg.wide_offset_m
                    if decoy == DECOY_WIDE_STAY
                    else rng.uniform(*cfg.stay_offset_m)
                )
                bearing = rng.uniform(0.0, 360.0)
                next_b += 1
                synthetic += _synthetic_b(
                    host, next_b, start, start + dur, offset_m / 1000, bearing, cfg
                )
                stays.append(Stay(host_mmsi, next_b, start, start + dur, offset_m, decoy))
                used.add(host_mmsi)
                placed += 1
                break

    cuts: list[GapCut] = []
    for m in candidates():
        if len(cuts) >= cfg.gaps:
            break
        cut = _plan_gap(timelines[m], cfg, rng)
        if cut is not None:
            cuts.append(cut)
            used.add(m)
    shifts: list[Shift] = []
    for single, want, km_range in (
        (False, cfg.teleports, cfg.teleport_km),
        (True, cfg.glitches, cfg.glitch_km),
    ):
        got = 0
        for m in candidates():
            if got >= want:
                break
            shift = _plan_shift(timelines[m], cfg, rng, km_range, single)
            if shift is not None:
                shifts.append(shift)
                used.add(m)
                got += 1

    requested = {
        "DARK_GAP": cfg.gaps,
        "TELEPORT": cfg.teleports,
        "glitch": cfg.glitches,
        "RENDEZVOUS": cfg.rendezvous,
        "short_stay": cfg.short_stays,
        "wide_stay": cfg.wide_stays,
    }
    placed_counts = {
        "DARK_GAP": len(cuts),
        "TELEPORT": sum(1 for s in shifts if not s.single),
        "glitch": sum(1 for s in shifts if s.single),
        "RENDEZVOUS": sum(1 for s in stays if s.decoy is None),
        "short_stay": sum(1 for s in stays if s.decoy == DECOY_SHORT_STAY),
        "wide_stay": sum(1 for s in stays if s.decoy == DECOY_WIDE_STAY),
    }
    synthetic.sort(key=lambda r: (r.ts_ms, r.mmsi))
    return Plan(
        seed=seed,
        cuts=tuple(cuts),
        shifts=tuple(shifts),
        stays=tuple(stays),
        synthetic=tuple(synthetic),
        requested=requested,
        placed=placed_counts,
    )
