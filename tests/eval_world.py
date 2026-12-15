"""A small synthetic *clean* replay for the evaluation's tests (DESIGN §8), as DMA CSV lines.

25 vessels sail north at 12 kn for 8 h, reporting every 30 s, in lanes 0.1 degree apart
(~6 km: no accidental meetings); 8 more lie at anchor, reporting every 3 min, spread out so
none is near another. Everything is inside the prepared replay's bbox with room to spare, so
the edge rule never removes a candidate. No anomalies: each test injects its own.
"""

from collections.abc import Iterator
from functools import cache
from typing import Final

from darkwake.domain.models import NavStatus, PositionReport, ShipCategory
from darkwake.eval.inject import report_to_row
from darkwake.ingest.dma_csv import Columns

T0: Final = 1_796_882_400_000  # 2026-12-10 06:00 UTC
HOURS: Final = 8
KN: Final = 12.0
KM_PER_DEG_LAT: Final = 111.195
HEADER: Final = (
    "# Timestamp,Type of mobile,MMSI,Latitude,Longitude,Navigational status,ROT,SOG,COG,"
    "Heading,IMO,Callsign,Name,Ship type,Cargo type,Width,Length,"
    "Type of position fixing device,Draught,Destination,ETA,Data source type,A,B,C,D"
)
MOVERS: Final = tuple(219_100_001 + i for i in range(25))
ANCHORED: Final = tuple(219_200_001 + i for i in range(8))
COLS: Final = Columns.from_header(HEADER.split(","))


@cache
def fixes() -> tuple[PositionReport, ...]:
    out: list[PositionReport] = []
    for lane, mmsi in enumerate(MOVERS):
        for ts in range(T0, T0 + HOURS * 3_600_000, 30_000):
            north = KN * 1.852 * (ts - T0) / 3_600_000
            out.append(
                PositionReport(
                    mmsi=mmsi,
                    ts_ms=ts,
                    lat=55.6 + north / KM_PER_DEG_LAT,
                    lon=9.9 + 0.1 * lane,
                    sog_kn=KN,
                    cog_deg=0.0,
                    nav_status=NavStatus.UNDER_WAY_USING_ENGINE,
                    ship_category=ShipCategory.CARGO,
                    source="world",
                )
            )
    for k, mmsi in enumerate(ANCHORED):
        for ts in range(T0, T0 + HOURS * 3_600_000, 180_000):
            out.append(
                PositionReport(
                    mmsi=mmsi,
                    ts_ms=ts,
                    lat=56.0 + 0.25 * (k % 4),
                    lon=10.0 + 0.5 * (k // 4) + 0.01 * (k % 4),
                    sog_kn=0.1,
                    cog_deg=0.0,
                    nav_status=NavStatus.AT_ANCHOR,
                    ship_category=ShipCategory.TANKER,
                    source="world",
                )
            )
    out.sort(key=lambda r: (r.ts_ms, r.mmsi))
    return tuple(out)


def lines() -> Iterator[str]:
    """The world as DMA CSV text lines, in time order."""
    yield HEADER + "\n"
    for r in fixes():
        yield ",".join(report_to_row(r, COLS)) + "\n"
