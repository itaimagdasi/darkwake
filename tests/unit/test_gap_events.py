"""Slice 2.4: gap detector outputs become events with one shared identity."""

import pytest

from darkwake.detectors.gap import GapClosed, GapConfig, GapDetector, GapOpened
from darkwake.detectors.gap_events import gap_close_event, gap_open_event
from darkwake.domain.events import AnomalyStatus, AnomalyType
from darkwake.domain.models import PositionReport
from darkwake.stream.codec import decode_event, encode_event


def fix(t_s: int, lat: float = 57.0, lon: float = 10.0) -> PositionReport:
    return PositionReport(
        mmsi=219_000_001, ts_ms=t_s * 1000, lat=lat, lon=lon, sog_kn=10.0, source="test"
    )


def gap() -> tuple[GapOpened, GapClosed]:
    d = GapDetector()
    for i in range(12):
        d.on_fix(fix(i * 60))
    (opened,) = d.on_watermark(10**12)
    (closed,) = d.on_fix(fix(11 * 60 + 3600, lat=57.1, lon=10.2))
    assert isinstance(opened, GapOpened)
    assert isinstance(closed, GapClosed)
    return opened, closed


def test_open_and_close_share_one_key_and_id() -> None:
    opened, closed = gap()
    cfg = GapConfig()
    o, c = gap_open_event(opened, cfg), gap_close_event(closed, cfg)

    assert o.key == c.key == f"DARK_GAP:219000001:{11 * 60 * 1000}"
    assert o.id == c.id  # CLOSE is an UPDATE of the OPEN row
    assert (o.type, o.status) == (AnomalyType.DARK_GAP, AnomalyStatus.OPEN)
    assert (c.type, c.status) == (AnomalyType.DARK_GAP, AnomalyStatus.CLOSED)


def test_open_is_a_point_at_the_last_fix_and_close_a_line_to_the_reappearance() -> None:
    opened, closed = gap()
    cfg = GapConfig()
    o, c = gap_open_event(opened, cfg), gap_close_event(closed, cfg)

    assert o.geom_wkt == "POINT(10.0 57.0)"
    assert o.end_ts_ms is None
    assert c.geom_wkt == "LINESTRING(10.0 57.0, 10.2 57.1)"
    assert c.end_ts_ms == (11 * 60 + 3600) * 1000
    assert (c.lat, c.lon) == (57.1, 10.2)


def test_close_details_carry_the_measurements_and_thresholds() -> None:
    _, closed = gap()
    c = gap_close_event(closed, GapConfig())
    assert c.details["duration_min"] == 60.0
    assert c.details["displacement_km"] == pytest.approx(closed.displacement_km)
    assert c.details["implied_kn"] == pytest.approx(closed.implied_kn)
    assert c.details["gap_ms"] == 30 * 60_000
    assert c.score == pytest.approx(0.5)


def test_events_survive_the_stream_codec() -> None:
    opened, closed = gap()
    for event in (gap_open_event(opened, GapConfig()), gap_close_event(closed, GapConfig())):
        notice = decode_event(encode_event(event))
        assert (notice.key, notice.id) == (event.key, str(event.id))
        assert notice.status == event.status.value
        assert (notice.start_ts_ms, notice.end_ts_ms) == (event.start_ts_ms, event.end_ts_ms)
