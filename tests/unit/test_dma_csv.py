import io
from collections import Counter
from datetime import UTC, datetime
from pathlib import Path

import pytest
from pydantic import ValidationError

from darkwake.domain.models import NavStatus, PositionReport, ShipCategory
from darkwake.ingest.dma_csv import (
    NAV_STATUS_LABELS,
    SHIP_CATEGORY_LABELS,
    Columns,
    DmaFormatError,
    Rejected,
    RejectReason,
    is_valid_mmsi,
    parse_row,
    parse_timestamp_ms,
    read_dma_csv,
)

FIXTURE = Path(__file__).resolve().parents[1] / "fixtures" / "mini.csv"
HEADER = [
    "# Timestamp", "Type of mobile", "MMSI", "Latitude", "Longitude", "Navigational status",
    "ROT", "SOG", "COG", "Heading", "IMO", "Callsign", "Name", "Ship type", "Cargo type",
    "Width", "Length", "Type of position fixing device", "Draught", "Destination", "ETA",
    "Data source type", "A", "B", "C", "D",
]  # fmt: skip
COLS = Columns.from_header(HEADER)

# A real Class A row from 2026-12-10 (docs/data.md), as a dict so tests can override fields.
GOOD = dict.fromkeys(HEADER, "") | {
    "# Timestamp": "10/12/2026 06:00:00",
    "Type of mobile": "Class A",
    "MMSI": "266331000",
    "Latitude": "56.064997",
    "Longitude": "11.087395",
    "Navigational status": "Under way using engine",
    "SOG": "15.9",
    "COG": "203.9",
    "Heading": "207",
    "Ship type": "Cargo",
    "Data source type": "AIS",
}


def make_row(**overrides: str) -> list[str]:
    """Row from GOOD; keyword names use the column name with spaces/'#' removed."""
    by_key = {name.removeprefix("# ").replace(" ", "_").lower(): name for name in HEADER}
    values = GOOD | {by_key[key]: value for key, value in overrides.items()}
    return [values[name] for name in HEADER]


def parse(**overrides: str) -> PositionReport | Rejected:
    return parse_row(make_row(**overrides), COLS, line=2)


def accepted(**overrides: str) -> PositionReport:
    result = parse(**overrides)
    assert isinstance(result, PositionReport), result
    return result


# ------------------------------------------------------------------ happy path


def test_parses_a_real_row_into_a_position_report() -> None:
    report = accepted()

    assert report == PositionReport(
        mmsi=266331000,
        ts_ms=int(datetime(2026, 12, 10, 6, 0, 0, tzinfo=UTC).timestamp()) * 1000,
        lat=56.064997,
        lon=11.087395,
        sog_kn=15.9,
        cog_deg=203.9,
        heading_deg=207,
        nav_status=NavStatus.UNDER_WAY_USING_ENGINE,
        ship_category=ShipCategory.CARGO,
        source="dma",
    )


# ------------------------------------------------------------------ reject reasons

REJECT_CASES = [
    # (overrides, expected reason) — order matters: the first failing check wins.
    ({"type_of_mobile": "Base Station"}, RejectReason.NOT_A_VESSEL),
    ({"type_of_mobile": "AtoN"}, RejectReason.NOT_A_VESSEL),
    ({"type_of_mobile": "Man Overboard Device"}, RejectReason.NOT_A_VESSEL),
    ({"type_of_mobile": "Base Station", "latitude": "91.000000"}, RejectReason.NOT_A_VESSEL),
    ({"mmsi": "3638"}, RejectReason.INVALID_MMSI),
    ({"mmsi": "119000191"}, RejectReason.INVALID_MMSI),  # MID 119 is not a flag state
    ({"mmsi": "3638", "latitude": "91.000000"}, RejectReason.INVALID_MMSI),
    ({"latitude": "91.000000", "longitude": "0.000000"}, RejectReason.POSITION_NOT_AVAILABLE),
    ({"latitude": "57.0", "longitude": "181.000000"}, RejectReason.POSITION_NOT_AVAILABLE),
    ({"latitude": "91.000000", "longitude": "181.000000"}, RejectReason.POSITION_NOT_AVAILABLE),
    ({"latitude": "95.5"}, RejectReason.POSITION_OUT_OF_RANGE),
    ({"longitude": "-180.5"}, RejectReason.POSITION_OUT_OF_RANGE),
    ({"latitude": "nan"}, RejectReason.POSITION_OUT_OF_RANGE),
    ({"latitude": "inf"}, RejectReason.POSITION_OUT_OF_RANGE),
    ({"latitude": ""}, RejectReason.MALFORMED),
    ({"longitude": "11,087395"}, RejectReason.MALFORMED),  # the README's comma decimal
    ({"timestamp": "2026-12-10 06:00:00"}, RejectReason.MALFORMED),
]


@pytest.mark.parametrize(("overrides", "reason"), REJECT_CASES)
def test_rejects_with_exactly_one_reason(overrides: dict[str, str], reason: RejectReason) -> None:
    result = parse(**overrides)

    assert isinstance(result, Rejected)
    assert result.reason is reason
    assert result.line == 2


def test_rejects_rows_with_the_wrong_number_of_columns() -> None:
    result = parse_row(make_row()[:-1], COLS, line=7)

    assert result == Rejected(RejectReason.MALFORMED, 7, "25 columns, want 26")


@pytest.mark.parametrize(
    ("text", "valid"),
    [
        ("266331000", True),
        ("201000000", True),  # lowest ship-station MID
        ("775999999", True),  # highest ship-station MID
        ("200999999", False),
        ("776000000", False),
        ("2190049", False),  # 7 digits: base station
        ("0219000001", False),  # 10 digits
        ("21933100A", False),
        ("\uff1266331000", False),  # full-width "2": isdigit() is True, isascii() is not
        ("", False),
    ],
)
def test_mmsi_validation(text: str, valid: bool) -> None:
    assert is_valid_mmsi(text) is valid


# ------------------------------------------------------------------ timestamps


def test_timestamp_is_utc_epoch_milliseconds() -> None:
    assert parse_timestamp_ms("01/01/1970 00:00:01") == 1000
    assert parse_timestamp_ms("29/03/2026 02:30:00") == 1774751400000  # inside the DST gap


@pytest.mark.parametrize(
    "text",
    [
        "2026-12-10 06:00:00",  # ISO, not DMA
        "31/02/2026 00:00:00",  # impossible date
        "10/12/2026 24:00:00",  # impossible hour
        "10/12/2026 06:00",  # truncated
        "",
    ],
)
def test_timestamp_rejects_bad_input(text: str) -> None:
    with pytest.raises(ValueError):  # noqa: PT011 - ValueError is the contract
        parse_timestamp_ms(text)


# ------------------------------------------------------------------ optional kinematics


@pytest.mark.parametrize(
    ("overrides", "field", "expected"),
    [
        ({"sog": ""}, "sog_kn", None),
        ({"sog": "102.3"}, "sog_kn", None),  # "not available"
        ({"sog": "-1"}, "sog_kn", None),
        ({"sog": "0"}, "sog_kn", 0.0),
        ({"cog": "360"}, "cog_deg", None),  # "not available"
        ({"cog": "359.9"}, "cog_deg", 359.9),
        ({"heading": "511"}, "heading_deg", None),  # "not available"
        ({"heading": "abc"}, "heading_deg", None),
        ({"heading": "0"}, "heading_deg", 0),
    ],
)
def test_bad_kinematics_become_none_but_keep_the_position(
    overrides: dict[str, str], field: str, expected: float | None
) -> None:
    assert getattr(accepted(**overrides), field) == expected


# ------------------------------------------------------------------ labels

# Every label observed in a full DMA day (docs/data.md). A new label is a test failure.
OBSERVED_NAV_LABELS = [
    "Under way using engine", "Unknown value", "Engaged in fishing", "Moored",
    "Restricted maneuverability", "Constrained by her draught", "Under way sailing",
    "At anchor", "Reserved for future amendment [HSC]", "Power-driven vessel towing astern",
    "Power-driven vessel pushing ahead or towing alongside",
    "Reserved for future amendment [WIG]", "Reserved for future use", "Not under command",
    "AIS-SART (active)", "Aground",
]  # fmt: skip
OBSERVED_SHIP_LABELS = [
    "Cargo", "Fishing", "Passenger", "Undefined", "Tanker", "Other", "Tug", "Pilot", "SAR",
    "Dredging", "HSC", "Pleasure", "Military", "Sailing", "Law enforcement", "Port tender",
    "Towing", "Reserved", "Diving", "Not party to conflict", "Medical", "Towing long/wide",
    "WIG", "Anti-pollution", "Spare 1", "Spare 2",
]  # fmt: skip


def test_every_observed_label_has_a_mapping() -> None:
    assert set(OBSERVED_NAV_LABELS) == set(NAV_STATUS_LABELS)
    assert set(OBSERVED_SHIP_LABELS) == set(SHIP_CATEGORY_LABELS)


def test_nav_status_mapping_is_lossless() -> None:
    # 16 labels onto the 16 ITU codes: no two labels collapse into one status.
    assert sorted(NAV_STATUS_LABELS.values()) == list(NavStatus)


def test_unknown_labels_fall_back_to_not_defined() -> None:
    report = accepted(navigational_status="Hovering", ship_type="Submarine")

    assert report.nav_status is NavStatus.NOT_DEFINED
    assert report.ship_category is ShipCategory.UNDEFINED


# ------------------------------------------------------------------ header & stream


def test_header_columns_are_found_by_name_not_position() -> None:
    reordered = list(reversed(HEADER))
    row = list(reversed(make_row()))

    assert parse_row(row, Columns.from_header(reordered), line=2) == accepted()


def test_header_missing_a_required_column_is_a_format_error() -> None:
    with pytest.raises(DmaFormatError, match="MMSI"):
        Columns.from_header([c for c in HEADER if c != "MMSI"])


def test_empty_file_is_a_format_error() -> None:
    with pytest.raises(DmaFormatError, match="empty"):
        list(read_dma_csv(io.StringIO("")))


def test_fixture_parses_into_the_expected_mix() -> None:
    with FIXTURE.open(encoding="utf-8", newline="") as fh:
        results = list(read_dma_csv(fh))

    rejected = Counter(r.reason for r in results if isinstance(r, Rejected))
    accepted_mmsis = {r.mmsi for r in results if isinstance(r, PositionReport)}
    # See the fixture table in docs/data.md: every rejection is accounted for.
    assert rejected == {
        RejectReason.NOT_A_VESSEL: 343 + 215,  # base station + AtoN
        RejectReason.INVALID_MMSI: 653,  # MMSI 3638
        RejectReason.POSITION_NOT_AVAILABLE: 197,  # BELA MARIE, lat 91 / lon 0
    }
    assert accepted_mmsis == {219017081, 470689000, 248886000, 219027899, 219012003}
    assert len(results) == 5198


# ------------------------------------------------------------------ domain invariants


@pytest.mark.parametrize(
    "bad",
    [{"lat": 95.0}, {"lon": float("nan")}, {"mmsi": 3638}, {"sog_kn": 102.3}, {"source": ""}],
)
def test_position_report_enforces_its_invariants(bad: dict[str, object]) -> None:
    # The model guards every adapter, not just DMA: aisstream.io data will hit the same rules.
    with pytest.raises(ValidationError):
        PositionReport.model_validate(accepted().model_dump() | bad)


def test_position_report_is_immutable() -> None:
    with pytest.raises(ValidationError):
        accepted().lat = 0.0  # type: ignore[misc]
