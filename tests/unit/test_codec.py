import orjson
import pytest

from darkwake.domain.models import NavStatus, PositionReport, ShipCategory
from darkwake.stream.codec import (
    ShardWatermark,
    UnsupportedPayloadError,
    Watermark,
    decode_message,
    decode_position,
    decode_slow_message,
    encode_position,
    encode_shard_watermark,
    encode_slow_sample,
    encode_watermark,
)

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


def test_watermark_round_trip() -> None:
    assert decode_message(encode_watermark(1796882460000)) == Watermark(ts_ms=1796882460000)


def test_watermark_payload_matches_the_documented_schema() -> None:
    assert orjson.loads(encode_watermark(42)) == {"v": 1, "type": "wm", "ts": 42}


def test_decode_message_still_decodes_positions() -> None:
    assert decode_message(encode_position(REPORT, ingest_ms=7)) == (REPORT, 7)


def test_decode_position_refuses_a_watermark() -> None:
    with pytest.raises(UnsupportedPayloadError):
        decode_position(encode_watermark(1))


@pytest.mark.parametrize("change", [{"v": 2}, {"type": "mystery"}])
def test_decode_message_refuses_unknown_version_or_type(change: dict[str, object]) -> None:
    with pytest.raises(UnsupportedPayloadError):
        decode_message(orjson.dumps({"v": 1, "type": "wm", "ts": 1} | change))


# ------------------------------------------------------------------ positions.slow


def test_slow_sample_round_trip_is_lossless() -> None:
    assert decode_slow_message(encode_slow_sample(REPORT)) == REPORT


def test_slow_sample_has_its_own_type_so_a_shard_consumer_rejects_it() -> None:
    payload = encode_slow_sample(REPORT)
    assert orjson.loads(payload)["type"] == "slow"
    assert b"ingest_ms" not in payload
    with pytest.raises(UnsupportedPayloadError):
        decode_message(payload)  # a tracker must never mistake it for a position


def test_shard_watermark_round_trip_and_it_is_not_a_heartbeat() -> None:
    payload = encode_shard_watermark(3, 1_796_882_400_000)
    assert decode_slow_message(payload) == ShardWatermark(shard=3, ts_ms=1_796_882_400_000)
    assert orjson.loads(payload) == {"v": 1, "type": "wm", "shard": 3, "ts": 1_796_882_400_000}


def test_a_plain_heartbeat_is_not_a_shard_watermark() -> None:
    with pytest.raises(UnsupportedPayloadError):
        decode_slow_message(encode_watermark(42))  # no shard: cannot say whose clock it is


def test_a_position_is_not_a_slow_sample() -> None:
    with pytest.raises(UnsupportedPayloadError):
        decode_slow_message(encode_position(REPORT, ingest_ms=1))


@pytest.mark.parametrize("change", [{"v": 2}, {"type": "mystery"}])
def test_slow_messages_of_another_version_or_type_are_refused(change: dict[str, object]) -> None:
    good = orjson.loads(encode_slow_sample(REPORT))
    with pytest.raises(UnsupportedPayloadError):
        decode_slow_message(orjson.dumps(good | change))
