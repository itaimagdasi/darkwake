"""DMA CSV adapter: raw rows -> :class:`PositionReport`, or a :class:`Rejected` with a reason.

Rejection is a normal outcome, not an exception: about a fifth of a DMA day is not a
usable vessel position, and the reasons are counted as metrics (slice 1.2). Checks run
in a fixed order, cheapest and most decisive first, so a row has exactly one reason:

    MALFORMED -> NOT_A_VESSEL -> INVALID_MMSI -> (timestamp/coords) MALFORMED
              -> POSITION_NOT_AVAILABLE -> POSITION_OUT_OF_RANGE

Optional kinematics (SOG, COG, heading) are lenient: a "not available" sentinel or an
unusable value becomes ``None`` instead of discarding a perfectly good position.
All quirks handled here are measured in docs/data.md.
"""

from __future__ import annotations

import csv
import math
from collections.abc import Iterable, Iterator, Sequence
from dataclasses import dataclass
from datetime import UTC, datetime
from enum import StrEnum

from darkwake.domain.models import MMSI_MAX, MMSI_MIN, NavStatus, PositionReport, ShipCategory

SOURCE = "dma"
VESSEL_CLASSES = frozenset({"Class A", "Class B"})

NAV_STATUS_LABELS: dict[str, NavStatus] = {
    "Under way using engine": NavStatus.UNDER_WAY_USING_ENGINE,
    "At anchor": NavStatus.AT_ANCHOR,
    "Not under command": NavStatus.NOT_UNDER_COMMAND,
    "Restricted maneuverability": NavStatus.RESTRICTED_MANOEUVRABILITY,
    "Constrained by her draught": NavStatus.CONSTRAINED_BY_DRAUGHT,
    "Moored": NavStatus.MOORED,
    "Aground": NavStatus.AGROUND,
    "Engaged in fishing": NavStatus.ENGAGED_IN_FISHING,
    "Under way sailing": NavStatus.UNDER_WAY_SAILING,
    "Reserved for future amendment [HSC]": NavStatus.RESERVED_HSC,
    "Reserved for future amendment [WIG]": NavStatus.RESERVED_WIG,
    "Power-driven vessel towing astern": NavStatus.TOWING_ASTERN,
    "Power-driven vessel pushing ahead or towing alongside": (
        NavStatus.PUSHING_AHEAD_OR_TOWING_ALONGSIDE
    ),
    "Reserved for future use": NavStatus.RESERVED,
    "AIS-SART (active)": NavStatus.AIS_SART_ACTIVE,
    "Unknown value": NavStatus.NOT_DEFINED,
}

SHIP_CATEGORY_LABELS: dict[str, ShipCategory] = {
    "Undefined": ShipCategory.UNDEFINED,
    "WIG": ShipCategory.WIG,
    "Fishing": ShipCategory.FISHING,
    "Towing": ShipCategory.TOWING,
    "Towing long/wide": ShipCategory.TOWING_LONG_WIDE,
    "Dredging": ShipCategory.DREDGING,
    "Diving": ShipCategory.DIVING,
    "Military": ShipCategory.MILITARY,
    "Sailing": ShipCategory.SAILING,
    "Pleasure": ShipCategory.PLEASURE,
    "Reserved": ShipCategory.RESERVED,
    "HSC": ShipCategory.HSC,
    "Pilot": ShipCategory.PILOT,
    "SAR": ShipCategory.SAR,
    "Tug": ShipCategory.TUG,
    "Port tender": ShipCategory.PORT_TENDER,
    "Anti-pollution": ShipCategory.ANTI_POLLUTION,
    "Law enforcement": ShipCategory.LAW_ENFORCEMENT,
    "Spare 1": ShipCategory.SPARE,
    "Spare 2": ShipCategory.SPARE,
    "Medical": ShipCategory.MEDICAL,
    "Not party to conflict": ShipCategory.NONCOMBATANT,
    "Passenger": ShipCategory.PASSENGER,
    "Cargo": ShipCategory.CARGO,
    "Tanker": ShipCategory.TANKER,
    "Other": ShipCategory.OTHER,
}

LAT_NOT_AVAILABLE = 91.0
LON_NOT_AVAILABLE = 181.0
SOG_NOT_AVAILABLE = 102.3
COG_NOT_AVAILABLE = 360.0
HEADING_NOT_AVAILABLE = 511


class RejectReason(StrEnum):
    MALFORMED = "malformed"
    NOT_A_VESSEL = "not_a_vessel"
    INVALID_MMSI = "invalid_mmsi"
    POSITION_NOT_AVAILABLE = "position_not_available"
    POSITION_OUT_OF_RANGE = "position_out_of_range"


@dataclass(frozen=True, slots=True)
class Rejected:
    reason: RejectReason
    line: int
    detail: str = ""


type ParseResult = PositionReport | Rejected


class DmaFormatError(ValueError):
    """The file itself is unusable (empty, or a required column is missing)."""


@dataclass(frozen=True, slots=True)
class Columns:
    """Column positions resolved from the header by *name*, so a reordered export still works."""

    width: int
    timestamp: int
    mobile: int
    mmsi: int
    lat: int
    lon: int
    nav_status: int
    sog: int
    cog: int
    heading: int
    ship_type: int

    @classmethod
    def from_header(cls, header: Sequence[str]) -> Columns:
        # DMA's first column is literally "# Timestamp".
        names = [name.removeprefix("# ").strip() for name in header]
        wanted = {
            "timestamp": "Timestamp",
            "mobile": "Type of mobile",
            "mmsi": "MMSI",
            "lat": "Latitude",
            "lon": "Longitude",
            "nav_status": "Navigational status",
            "sog": "SOG",
            "cog": "COG",
            "heading": "Heading",
            "ship_type": "Ship type",
        }
        missing = [column for column in wanted.values() if column not in names]
        if missing:
            raise DmaFormatError(f"missing required column(s): {', '.join(missing)}")
        return cls(width=len(names), **{f: names.index(col) for f, col in wanted.items()})


def parse_timestamp_ms(text: str) -> int:
    """``dd/mm/yyyy HH:MM:SS`` (UTC, see docs/data.md) -> epoch milliseconds.

    Slicing plus ``datetime(...)`` is much faster than ``strptime`` and still rejects
    impossible dates (31/02, hour 24) because ``datetime`` validates its arguments.
    """
    if len(text) != 19 or text[2] != "/" or text[5] != "/" or text[13] != ":":
        raise ValueError(f"bad DMA timestamp: {text!r}")
    moment = datetime(
        int(text[6:10]),
        int(text[3:5]),
        int(text[0:2]),
        int(text[11:13]),
        int(text[14:16]),
        int(text[17:19]),
        tzinfo=UTC,
    )
    return int(moment.timestamp()) * 1000


def is_valid_mmsi(text: str) -> bool:
    # isascii() first: str.isdigit() is True for e.g. "²", which int() then rejects.
    return (
        len(text) == 9 and text.isascii() and text.isdigit() and MMSI_MIN <= int(text) <= MMSI_MAX
    )


def _optional_float(text: str, not_available: float) -> float | None:
    """Empty, unparseable, non-finite, negative or >= the sentinel -> None."""
    if not text:
        return None
    try:
        value = float(text)
    except ValueError:
        return None
    if not math.isfinite(value) or value < 0 or value >= not_available:
        return None
    return value


def _optional_heading(text: str) -> int | None:
    if not text:
        return None
    try:
        value = int(text)
    except ValueError:
        return None
    return value if 0 <= value <= 359 else None  # 511 = not available


def parse_row(row: Sequence[str], cols: Columns, line: int) -> ParseResult:
    if len(row) != cols.width:
        return Rejected(RejectReason.MALFORMED, line, f"{len(row)} columns, want {cols.width}")
    if row[cols.mobile] not in VESSEL_CLASSES:
        return Rejected(RejectReason.NOT_A_VESSEL, line, row[cols.mobile])
    mmsi_text = row[cols.mmsi]
    if not is_valid_mmsi(mmsi_text):
        return Rejected(RejectReason.INVALID_MMSI, line, mmsi_text)
    try:
        ts_ms = parse_timestamp_ms(row[cols.timestamp])
        lat, lon = float(row[cols.lat]), float(row[cols.lon])
    except ValueError as exc:
        return Rejected(RejectReason.MALFORMED, line, str(exc))
    # Either coordinate alone marks "not available": real rows pair lat 91 with lon 0.
    if lat == LAT_NOT_AVAILABLE or lon == LON_NOT_AVAILABLE:
        return Rejected(RejectReason.POSITION_NOT_AVAILABLE, line)
    # Written as "not inside" so NaN (all comparisons False) is rejected too.
    if not (-90 <= lat <= 90 and -180 <= lon <= 180):
        return Rejected(RejectReason.POSITION_OUT_OF_RANGE, line, f"{lat},{lon}")
    return PositionReport(
        mmsi=int(mmsi_text),
        ts_ms=ts_ms,
        lat=lat,
        lon=lon,
        sog_kn=_optional_float(row[cols.sog], SOG_NOT_AVAILABLE),
        cog_deg=_optional_float(row[cols.cog], COG_NOT_AVAILABLE),
        heading_deg=_optional_heading(row[cols.heading]),
        nav_status=NAV_STATUS_LABELS.get(row[cols.nav_status], NavStatus.NOT_DEFINED),
        ship_category=SHIP_CATEGORY_LABELS.get(row[cols.ship_type], ShipCategory.UNDEFINED),
        source=SOURCE,
    )


def read_dma_csv(lines: Iterable[str]) -> Iterator[ParseResult]:
    """Stream a DMA CSV (header first). One result per data row, in file order."""
    reader = csv.reader(lines)
    try:
        header = next(reader)
    except StopIteration:
        raise DmaFormatError("empty file: no header row") from None
    cols = Columns.from_header(header)
    for row in reader:
        # reader.line_num counts physical lines, so it stays right even if a quoted field
        # (e.g. a vessel name) ever contains a newline.
        yield parse_row(row, cols, reader.line_num)
