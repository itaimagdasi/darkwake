"""Slice 3.3: rendezvous detector outputs become events with one shared identity (DESIGN §6.3)."""

import pytest

from darkwake.detectors.rendezvous import (
    CloseReason,
    PairClosed,
    PairOpened,
    RendezvousConfig,
)
from darkwake.detectors.rendezvous_events import (
    rendezvous_close_event,
    rendezvous_open_event,
    rendezvous_score,
)
from darkwake.domain.events import AnomalyStatus, AnomalyType
from darkwake.domain.models import PositionReport
from darkwake.stream.codec import decode_event, encode_event

T0 = 1_796_882_400_000
CFG = RendezvousConfig()
A, B = 219_000_001, 219_000_002


def sample(mmsi: int, lat: float, lon: float, ts_ms: int = T0) -> PositionReport:
    return PositionReport(mmsi=mmsi, ts_ms=ts_ms, lat=lat, lon=lon, sog_kn=0.4, source="test")


def pair() -> tuple[PairOpened, PairClosed]:
    a, b = sample(A, 57.5, 10.5), sample(B, 57.5, 10.504)
    opened = PairOpened(a, b, start_ts_ms=T0, tick_ms=T0 + 3_600_000, km=0.24)
    closed = PairClosed(a, b, T0, T0 + 5_400_000, T0 + 5_520_000, 0.31, CloseReason.DISTANCE)
    return opened, closed


def test_open_and_close_share_one_key_and_id() -> None:
    opened, closed = pair()
    o, c = rendezvous_open_event(opened, CFG), rendezvous_close_event(closed, CFG)

    assert o.key == c.key == f"RENDEZVOUS:{A}:{B}:{T0}"
    assert o.id == c.id  # CLOSE is an UPDATE of the OPEN row
    assert (o.type, o.status) == (AnomalyType.RENDEZVOUS, AnomalyStatus.OPEN)
    assert (c.type, c.status) == (AnomalyType.RENDEZVOUS, AnomalyStatus.CLOSED)
    assert (o.mmsi, o.other_mmsi) == (A, B)
    assert o.mmsi < (o.other_mmsi or 0)


def test_the_event_sits_at_the_midpoint_of_the_two_vessels() -> None:
    opened, _ = pair()
    e = rendezvous_open_event(opened, CFG)
    assert (e.lat, e.lon) == pytest.approx((57.5, 10.502))
    assert e.geom_wkt == f"POINT({e.lon!r} {e.lat!r})"  # lon lat order


def test_close_carries_the_end_and_the_reason() -> None:
    _, closed = pair()
    e = rendezvous_close_event(closed, CFG)
    assert e.end_ts_ms == T0 + 5_400_000  # the last sighting, not the tick that noticed
    assert e.details["duration_min"] == 90.0
    assert e.details["close_reason"] == "DISTANCE"
    assert e.details["closed_tick_ms"] == T0 + 5_520_000


def test_thresholds_are_recorded_with_the_event() -> None:
    opened, _ = pair()
    d = rendezvous_open_event(opened, CFG).details
    assert d["d_km"] == 0.5
    assert d["t_min_ms"] == 3_600_000
    assert d["close_factor"] == 1.5
    assert d["use_hysteresis"] is True
    assert d["opened_tick_ms"] == T0 + 3_600_000


@pytest.mark.parametrize(
    ("minutes", "score"), [(0, 0.0), (60, 0.25), (120, 0.5), (240, 1.0), (1000, 1.0)]
)
def test_score_grows_with_the_duration_and_is_capped(minutes: int, score: float) -> None:
    assert rendezvous_score(minutes * 60_000, CFG) == pytest.approx(score)


def test_events_are_deterministic() -> None:
    opened, closed = pair()
    assert rendezvous_open_event(opened, CFG) == rendezvous_open_event(opened, CFG)
    assert rendezvous_close_event(closed, CFG) == rendezvous_close_event(closed, CFG)


def test_the_live_notice_names_both_vessels() -> None:
    opened, _ = pair()
    n = decode_event(encode_event(rendezvous_open_event(opened, CFG)))
    assert (n.type, n.op, n.mmsi, n.other_mmsi) == ("RENDEZVOUS", "open", A, B)
