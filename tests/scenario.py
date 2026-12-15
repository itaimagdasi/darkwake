"""A small synthetic shard input with every anomaly the tracker knows, for 2.5's tests.

Ten vessels sail north at 12 kn and report every 20 s for 150 min of event time. On top:

    DARK          silent 60 -> 110 min                  DARK_GAP open + close
    DARK_FOREVER  silent from 100 min to the end        DARK_GAP open, never closed
    JUMPER        +100 km east from 80 min, stays       TELEPORT
    GLITCHY       one fix 30 km off at 40 min           glitch: dropped, no event
    HELD          +100 km east at 70 min, then silent   TELEPORT, and one DARK_GAP from the
                  until 115 min, then sails on there    jump point: the spoof-hold case

``HELD`` is the gap-clock case: its jump fix is held by the spoof detector for 45 min. Fed
the raw watermark, the gap detector would open a gap at the old position and close it on
the held fix, 20 s later: a false, short OPEN/CLOSE pair.

The arrival order is disturbed the way §8 does it: each fix arrives up to 30 s late (well
under the 60 s allowed lateness), every 7th fix is sent twice, and every 11th has a variant
copy (another SOG). Heartbeats follow the ingestor's rule (one per 10 s bucket of the
newest event time seen). Deterministic: a fixed seed.
"""

import random
from typing import Final

from darkwake.domain.models import NavStatus, PositionReport, ShipCategory
from darkwake.ingest.watermarks import WatermarkEmitter

T0: Final = 1_796_882_400_000  # 2026-12-10 06:00 UTC, the fixture's day
STEP_MS: Final = 20_000
MINUTES: Final = 150
KN: Final = 12.0
KM_PER_DEG_LAT: Final = 111.195
KM_PER_DEG_LON_57: Final = 60.56  # at 57 N

STEADY: Final = (219_000_101, 219_000_102, 219_000_103, 219_000_104, 219_000_105)
DARK: Final = 219_000_201
DARK_FOREVER: Final = 219_000_202
JUMPER: Final = 219_000_301
GLITCHY: Final = 219_000_302
HELD: Final = 219_000_401
ALL: Final = (*STEADY, DARK, DARK_FOREVER, JUMPER, GLITCHY, HELD)

type Message = PositionReport | int  # an int is a ``wm`` heartbeat's event time


def _minute(ts_ms: int) -> float:
    return (ts_ms - T0) / 60_000


def _fix(mmsi: int, ts_ms: int, east_km: float = 0.0, sog: float = KN) -> PositionReport:
    lane = ALL.index(mmsi)
    north_km = KN * 1.852 * (ts_ms - T0) / 3_600_000
    return PositionReport(
        mmsi=mmsi,
        ts_ms=ts_ms,
        lat=57.0 + north_km / KM_PER_DEG_LAT,
        lon=10.0 + 0.05 * lane + east_km / KM_PER_DEG_LON_57,
        sog_kn=sog,
        cog_deg=0.0,
        nav_status=NavStatus.UNDER_WAY_USING_ENGINE,
        ship_category=ShipCategory.CARGO,
        source="scenario",
    )


def _track(mmsi: int) -> list[PositionReport]:
    out: list[PositionReport] = []
    for ts in range(T0, T0 + MINUTES * 60_000, STEP_MS):
        m = _minute(ts)
        if mmsi == DARK and 60 <= m < 110:
            continue
        if mmsi == DARK_FOREVER and m >= 100:
            continue
        if mmsi == HELD and 70 < m < 115:
            continue
        east = 0.0
        if mmsi == JUMPER and m >= 80:
            east = 100.0
        if mmsi == GLITCHY and m == 40:
            east = 30.0
        if mmsi == HELD and m >= 70:
            east = 100.0
        out.append(_fix(mmsi, ts, east))
    return out


def scenario(seed: int = 7, heartbeat_ms: int = 10_000) -> list[Message]:
    rng = random.Random(seed)
    arrivals: list[tuple[int, int, PositionReport]] = []
    n = 0
    for mmsi in ALL:
        for r in _track(mmsi):
            n += 1
            copies = [r]
            if n % 7 == 0:
                copies.append(r)  # exact duplicate (two base stations)
            if n % 11 == 0:
                copies.append(r.model_copy(update={"sog_kn": KN + 0.1}))  # variant copy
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
