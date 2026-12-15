import orjson
import pytest

from darkwake.domain.models import NavStatus, PositionReport, ShipCategory
from darkwake.stream.codec import UnsupportedPayloadError, decode_position, encode_position

REPORT = PositionReport(
    mmsi=470689000,
    ts_ms=1796882400000,
    lat=57.696467,
    lon=10.624413,
    sog_kn=0.1,
    cog_deg=79.0,
    heading_deg=342,
    nav_status=NavStatus.AT_ANCHOR,
    ship_category=ShipCategory.TANKER,
    source="dma",
)


def test_round_trip_is_lossless() -> None:
    assert decode_position(encode_position(REPORT, ingest_ms=123)) == (REPORT, 123)


def test_round_trip_keeps_missing_kinematics_as_none() -> None:
    sparse = REPORT.model_copy(update={"sog_kn": None, "cog_deg": None, "heading_deg": None})

    assert decode_position(encode_position(sparse, ingest_ms=0))[0] == sparse


def test_payload_is_compact() -> None:
    # ~2 M entries per 6 h replay: the payload size is Redis memory.
    assert len(encode_position(REPORT, ingest_ms=1796882400123)) < 220


@pytest.mark.parametrize("change", [{"v": 2}, {"type": "wm"}, {"v": None}])
def test_unknown_version_or_type_is_refused(change: dict[str, object]) -> None:
    payload = orjson.dumps(orjson.loads(encode_position(REPORT, 0)) | change)

    with pytest.raises(UnsupportedPayloadError):
        decode_position(payload)
