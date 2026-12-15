"""Slice 2.3: identity of an event is a pure function of data (uuid5 over event_key)."""

import uuid

import pytest
from hypothesis import given
from hypothesis import strategies as st

from darkwake.detectors.spoof import DETECTOR_VERSION, Jump, SpoofConfig, Teleport
from darkwake.detectors.spoof_events import teleport_event
from darkwake.domain.events import (
    EVENT_NAMESPACE,
    AnomalyEvent,
    AnomalyStatus,
    AnomalyType,
    event_id,
    event_key,
    line_wkt,
    point_wkt,
)
from darkwake.domain.models import PositionReport
from darkwake.stream.codec import decode_event, encode_event

M1, M2 = 219_000_001, 219_000_002
T = 1_717_243_200_000


def make(**overrides: object) -> AnomalyEvent:
    base: dict[str, object] = {
        "type": AnomalyType.TELEPORT,
        "status": AnomalyStatus.CLOSED,
        "mmsi": M1,
        "start_ts_ms": T,
        "end_ts_ms": T,
        "score": 0.5,
        "geom_wkt": point_wkt(10.0, 57.0),
        "lat": 57.0,
        "lon": 10.0,
        "detector_version": "test/1",
    }
    return AnomalyEvent(**(base | overrides))  # type: ignore[arg-type]


def test_key_format_matches_the_design_example() -> None:
    assert event_key(AnomalyType.DARK_GAP, 219_000_123, 1_717_243_200_000) == (
        "DARK_GAP:219000123:1717243200000"
    )


def test_pair_key_is_symmetric() -> None:
    a = event_key(AnomalyType.RENDEZVOUS, M1, T, M2)
    assert a == event_key(AnomalyType.RENDEZVOUS, M2, T, M1)
    assert a == f"RENDEZVOUS:{M1}:{M2}:{T}"


@pytest.mark.parametrize(
    ("type_", "other"),
    [
        (AnomalyType.RENDEZVOUS, None),  # needs two vessels
        (AnomalyType.TELEPORT, M2),  # single-vessel type given a pair
        (AnomalyType.RENDEZVOUS, M1),  # a vessel with itself
    ],
)
def test_key_rejects_wrong_shape(type_: AnomalyType, other: int | None) -> None:
    with pytest.raises(ValueError, match=r"RENDEZVOUS|single|itself"):
        event_key(type_, M1, T, other)


def test_id_is_uuid5_of_the_key_and_stable() -> None:
    key = "TELEPORT:219000001:1717243200000"
    assert event_id(key) == uuid.uuid5(EVENT_NAMESPACE, key)
    # Pinned: if this changes, every event id in every database changes with it.
    assert str(event_id(key)) == "c30160ae-7803-53b0-9be9-076d4ae4bbad"


@given(
    st.sampled_from([AnomalyType.DARK_GAP, AnomalyType.TELEPORT]),
    st.integers(201_000_000, 775_999_999),
    st.integers(0, 2**42),
)
def test_distinct_inputs_give_distinct_ids(type_: AnomalyType, mmsi: int, ts: int) -> None:
    base = event_id(event_key(type_, mmsi, ts))
    assert base == event_id(event_key(type_, mmsi, ts))
    assert base != event_id(event_key(type_, mmsi, ts + 1))
    assert base != event_id(event_key(type_, mmsi + 1, ts))


def test_invariants() -> None:
    with pytest.raises(ValueError, match="CLOSED"):
        make(end_ts_ms=None)
    with pytest.raises(ValueError, match="precedes"):
        make(end_ts_ms=T - 1)
    with pytest.raises(ValueError, match="score"):
        make(score=1.5)
    with pytest.raises(ValueError, match="greater"):
        make(type=AnomalyType.RENDEZVOUS, other_mmsi=M1 - 1)
    assert make(status=AnomalyStatus.OPEN, end_ts_ms=None).status is AnomalyStatus.OPEN


def test_teleport_event_is_deterministic_and_closed() -> None:
    a = PositionReport(mmsi=M1, ts_ms=T, lat=57.0, lon=10.0, source="t")
    b = PositionReport(mmsi=M1, ts_ms=T + 60_000, lat=58.0, lon=10.0, source="t")
    tp = Teleport(a, b, Jump(distance_km=111.0, implied_kn=3600.0, vmax_kn=50.0), held_fixes=2)
    event = teleport_event(tp, SpoofConfig())
    assert event == teleport_event(tp, SpoofConfig())
    assert event.key == f"TELEPORT:{M1}:{T + 60_000}"  # starts at the first fix at the new place
    assert event.status is AnomalyStatus.CLOSED
    assert event.start_ts_ms == event.end_ts_ms == T + 60_000
    assert event.detector_version == DETECTOR_VERSION
    assert event.geom_wkt == line_wkt(10.0, 57.0, 10.0, 58.0)
    assert event.details["implied_kn"] == 3600.0
    assert event.details["held_fixes"] == 2


def test_wire_roundtrip_and_stable_bytes() -> None:
    event = make()
    payload = encode_event(event)
    assert payload == encode_event(event)
    notice = decode_event(payload)
    assert notice.id == str(event.id)
    assert (notice.op, notice.key, notice.type) == ("close", event.key, "TELEPORT")
    opened = make(status=AnomalyStatus.OPEN, end_ts_ms=None)
    assert decode_event(encode_event(opened)).op == "open"


def test_decode_rejects_other_payloads() -> None:
    from darkwake.stream.codec import UnsupportedPayloadError, encode_watermark

    with pytest.raises(UnsupportedPayloadError):
        decode_event(encode_watermark(1))
