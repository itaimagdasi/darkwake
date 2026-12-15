"""A shard input with rendezvous cases for slice 3.3's end-to-end tests (DESIGN §6.3).

Everything starts at ``T0`` and lasts 150 min of event time; every vessel reports every 30 s
(the slow sampler thins that to one a minute). Positions are offsets east of a base point at
57 N, so distances are known by construction.

    PAIR    A and B, 300 m apart, slow for 90 min. Then B drifts away east at 2 kn (still a
            "slow" vessel, so the stage sees it leave) and A stays.
            -> exactly one RENDEZVOUS: OPEN at minute 60, CLOSE decided at minute 99, with
               ``end_ts`` = minute 97 (B was 732 m away: inside the 750 m leave distance;
               at minute 98 it was 794 m, at 99 farther: two ticks apart).
    NEAR    E and F, 200 m apart for 40 min, then F sails off at 8 kn (no more slow samples).
            -> nothing: apart for less than T_MIN.
    WIDE    G and H, 700 m apart for the whole 150 min.
            -> nothing: never within D, so never a candidate.
    TUGS    I (a tug) and J, 100 m apart for the whole 150 min.
            -> nothing: tugs are never sampled, so the pair cannot form.

On top, optionally, the tracker scenario of slice 2.5 (ten vessels at 12 kn and their gaps,
teleports and glitches): none of them is slow, so the rendezvous stage must stay silent about
them and the tracker must still find theirs.

The arrival order is disturbed the way §8 does it (each fix up to 30 s late, every 7th sent
twice); heartbeats follow the ingestor's rule. Deterministic: a fixed seed.
"""

import random
from typing import Final

from darkwake.domain.models import NavStatus, PositionReport, ShipCategory
from darkwake.ingest.watermarks import WatermarkEmitter
from scenario import T0, Message, scenario

STEP_MS: Final = 30_000
MINUTES: Final = 150
KM_PER_DEG_LON_57_5: Final = 59.8

A: Final = 219_000_501
B: Final = 219_000_502
E: Final = 219_000_511
F: Final = 219_000_512
G: Final = 219_000_521
H: Final = 219_000_522
TUG: Final = 219_000_531
J: Final = 219_000_532
RENDEZVOUS_VESSELS: Final = (A, B, E, F, G, H, TUG, J)

PAIR_START: Final = T0
PAIR_OPEN_TICK: Final = T0 + 60 * 60_000
PAIR_END: Final = T0 + 97 * 60_000
PAIR_CLOSE_TICK: Final = T0 + 99 * 60_000


def _fix(
    mmsi: int,
    ts_ms: int,
    lat: float,
    east_m: float,
    sog: float = 0.5,
    ship: ShipCategory = ShipCategory.CARGO,
) -> PositionReport:
    return PositionReport(
        mmsi=mmsi,
        ts_ms=ts_ms,
        lat=lat,
        lon=10.5 + east_m / 1000 / KM_PER_DEG_LON_57_5,
        sog_kn=sog,
        cog_deg=90.0,
        nav_status=NavStatus.UNDER_WAY_USING_ENGINE,
        ship_category=ship,
        source="scenario",
    )


def _track(mmsi: int) -> list[PositionReport]:
    out: list[PositionReport] = []
    for ts in range(T0, T0 + MINUTES * 60_000, STEP_MS):
        m = (ts - T0) / 60_000
        match mmsi:
            case 219_000_501:  # A
                out.append(_fix(mmsi, ts, 57.5, 0))
            case 219_000_502:  # B: 300 m east, then drifts east at 2 kn = 61.7 m/min
                drift = 61.7 * max(0.0, m - 90)
                out.append(_fix(mmsi, ts, 57.5, 300 + drift, sog=2.0 if m >= 90 else 0.5))
            case 219_000_511:  # E
                out.append(_fix(mmsi, ts, 57.6, 0))
            case 219_000_512:  # F: 200 m east, sails off east at 8 kn after minute 40
                if m < 40:
                    out.append(_fix(mmsi, ts, 57.6, 200))
                else:
                    out.append(_fix(mmsi, ts, 57.6, 200 + 247.0 * (m - 40), sog=8.0))
            case 219_000_521:  # G
                out.append(_fix(mmsi, ts, 57.7, 0))
            case 219_000_522:  # H: 700 m east
                out.append(_fix(mmsi, ts, 57.7, 700))
            case 219_000_531:  # a tug
                out.append(_fix(mmsi, ts, 57.8, 0, ship=ShipCategory.TUG))
            case _:  # J: 100 m east of the tug
                out.append(_fix(mmsi, ts, 57.8, 100))
    return out


def rendezvous_scenario(
    seed: int = 11, noise: bool = True, heartbeat_ms: int = 10_000
) -> list[Message]:
    rng = random.Random(seed)
    reports = [r for mmsi in RENDEZVOUS_VESSELS for r in _track(mmsi)]
    if noise:
        reports += sorted(
            (m for m in scenario() if isinstance(m, PositionReport)), key=lambda r: r.ts_ms
        )
    arrivals: list[tuple[int, int, PositionReport]] = []
    for n, r in enumerate(reports, start=1):
        copies = [r, r] if n % 7 == 0 else [r]  # an exact duplicate (two base stations)
        for c in copies:
            arrivals.append((c.ts_ms + rng.randint(0, 30_000), len(arrivals), c))
    arrivals.sort(key=lambda a: (a[0], a[1]))
    emitter = WatermarkEmitter(heartbeat_ms)
    out: list[Message] = []
    for _, _, report in arrivals:
        beat = emitter.observe(report.ts_ms)
        if beat is not None:
            out.append(beat)
        out.append(report)
    return out
