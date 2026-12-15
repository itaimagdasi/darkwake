"""Source-agnostic AIS domain types.

Every source adapter (DMA CSV now, aisstream.io later) converts its own format into these
types. Detectors only ever see these, so they never learn source-specific quirks.
"""

from dataclasses import dataclass
from enum import IntEnum, StrEnum

from pydantic import BaseModel, ConfigDict, Field

# Ship-station MMSIs are 9 digits whose first three (the MID, Maritime Identification Digits)
# identify the flag state: 201 (Albania) .. 775 (Venezuela). Other prefixes are base
# stations (00), group calls (0), aids to navigation (99), SART/MOB/EPIRB (970/972/974)...
MMSI_MIN = 201_000_000
MMSI_MAX = 775_999_999


class NavStatus(IntEnum):
    """ITU-R M.1371 navigational status. DMA's text labels map to these 1:1 (lossless)."""

    UNDER_WAY_USING_ENGINE = 0
    AT_ANCHOR = 1
    NOT_UNDER_COMMAND = 2
    RESTRICTED_MANOEUVRABILITY = 3
    CONSTRAINED_BY_DRAUGHT = 4
    MOORED = 5
    AGROUND = 6
    ENGAGED_IN_FISHING = 7
    UNDER_WAY_SAILING = 8
    RESERVED_HSC = 9
    RESERVED_WIG = 10
    TOWING_ASTERN = 11
    PUSHING_AHEAD_OR_TOWING_ALONGSIDE = 12
    RESERVED = 13
    AIS_SART_ACTIVE = 14
    NOT_DEFINED = 15  # the AIS default value


class ShipCategory(StrEnum):
    """Ship type as a *category*, not an ITU number.

    ITU ship types are two-digit codes (e.g. 70-79 = cargo, the second digit carrying
    hazard class). DMA publishes only the category text ("Cargo"), so the second digit is
    gone at the source. Converting "Cargo" back to 70 would invent precision we don't have;
    the category is the honest common denominator across sources.
    """

    UNDEFINED = "UNDEFINED"
    WIG = "WIG"  # wing in ground
    FISHING = "FISHING"
    TOWING = "TOWING"
    TOWING_LONG_WIDE = "TOWING_LONG_WIDE"
    DREDGING = "DREDGING"
    DIVING = "DIVING"
    MILITARY = "MILITARY"
    SAILING = "SAILING"
    PLEASURE = "PLEASURE"
    RESERVED = "RESERVED"
    HSC = "HSC"  # high-speed craft
    PILOT = "PILOT"
    SAR = "SAR"  # search and rescue
    TUG = "TUG"
    PORT_TENDER = "PORT_TENDER"
    ANTI_POLLUTION = "ANTI_POLLUTION"
    LAW_ENFORCEMENT = "LAW_ENFORCEMENT"
    SPARE = "SPARE"
    MEDICAL = "MEDICAL"
    NONCOMBATANT = "NONCOMBATANT"  # "not party to conflict"
    PASSENGER = "PASSENGER"
    CARGO = "CARGO"
    TANKER = "TANKER"
    OTHER = "OTHER"


class PositionReport(BaseModel):
    """One validated position fix. Constructing it at all means the invariants hold.

    Units live in the field names on purpose: ``sog_kn`` can't be mistaken for m/s.
    """

    model_config = ConfigDict(frozen=True, extra="forbid", allow_inf_nan=False)

    mmsi: int = Field(ge=MMSI_MIN, le=MMSI_MAX)
    ts_ms: int = Field(ge=0, description="event time, epoch milliseconds, UTC")
    lat: float = Field(ge=-90, le=90)
    lon: float = Field(ge=-180, le=180)
    sog_kn: float | None = Field(default=None, ge=0, lt=102.3)  # 102.3 = "not available"
    cog_deg: float | None = Field(default=None, ge=0, lt=360)  # 360 = "not available"
    heading_deg: int | None = Field(default=None, ge=0, le=359)  # 511 = "not available"
    nav_status: NavStatus = NavStatus.NOT_DEFINED
    ship_category: ShipCategory = ShipCategory.UNDEFINED
    source: str = Field(min_length=1)


class PositionKind(StrEnum):
    """Why a fix was stored (D5, DESIGN §5.1). Mirrors the ``position_kind`` Postgres enum."""

    SAMPLED = "SAMPLED"  # first accepted fix of its 10 s event-time bucket
    ANCHOR = "ANCHOR"  # a fix an anomaly event refers to, stored whatever its bucket
    LATE = "LATE"  # arrived behind a newer fix of its vessel: evidence of disorder, not track
    GLITCH = "GLITCH"  # single-point outlier the spoof detector rejected: evidence, not track


@dataclass(frozen=True, slots=True)
class StoredFix:
    """A fix the persistence policy decided to write, and the reason."""

    report: PositionReport
    kind: PositionKind
