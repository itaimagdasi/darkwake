"""Slow-vessel sampling (DESIGN §6.3): what the trackers forward to the rendezvous stage."""

import orjson
import pytest

from darkwake.domain.models import NavStatus, PositionReport, ShipCategory
from darkwake.tracking.processor import Effects, ProcessorConfig, ShardProcessor
from darkwake.tracking.slow import EXCLUDED_CATEGORIES, SlowSampler

M = 219_000_001


def fix(
    ts_s: float,
    sog: float | None = 0.5,
    mmsi: int = M,
    ship: ShipCategory = ShipCategory.CARGO,
) -> PositionReport:
    return PositionReport(
        mmsi=mmsi,
        ts_ms=int(ts_s * 1000),
        lat=57.0,
        lon=10.0,
        sog_kn=sog,
        nav_status=NavStatus.UNDER_WAY_USING_ENGINE,
        ship_category=ship,
        source="test",
    )


def test_first_slow_fix_is_forwarded_then_one_per_interval() -> None:
    s = SlowSampler()
    admitted = [t for t in range(0, 300, 10) if s.admit(fix(t))]
    assert admitted == [0, 60, 120, 180, 240]


def test_exactly_one_interval_later_is_due_and_just_under_is_not() -> None:
    s = SlowSampler()
    assert s.admit(fix(0))
    assert not s.admit(fix(59.999))
    assert s.admit(fix(60))


@pytest.mark.parametrize(
    ("sog", "expected"), [(0.0, True), (3.0, True), (3.01, False), (12.0, False), (None, False)]
)
def test_only_slow_fixes_and_unknown_speed_is_not_slow(sog: float | None, expected: bool) -> None:
    assert SlowSampler().admit(fix(0, sog=sog)) is expected


@pytest.mark.parametrize("ship", sorted(EXCLUDED_CATEGORIES))
def test_vessels_that_legitimately_stay_alongside_are_excluded(ship: ShipCategory) -> None:
    assert not SlowSampler().admit(fix(0, ship=ship))


def test_excluded_categories_are_exactly_the_four_named_in_the_design() -> None:
    assert {c.value for c in EXCLUDED_CATEGORIES} == {"TUG", "PILOT", "SAR", "PORT_TENDER"}


def test_a_fast_fix_does_not_consume_the_interval() -> None:
    s = SlowSampler()
    assert not s.admit(fix(0, sog=12.0))
    assert s.admit(fix(10))  # the vessel slowed down: its first slow fix goes out at once


def test_vessels_are_independent() -> None:
    s = SlowSampler()
    assert s.admit(fix(0, mmsi=219_000_001))
    assert s.admit(fix(1, mmsi=219_000_002))
    assert len(s) == 2


def test_an_older_stray_fix_never_reopens_the_past() -> None:
    s = SlowSampler()
    assert s.admit(fix(100))
    assert not s.admit(fix(50))
    assert not s.admit(fix(159))
    assert s.admit(fix(160))


def test_snapshot_round_trip_through_json_keeps_the_decisions() -> None:
    a = SlowSampler()
    for t in (0, 30, 60, 90):
        a.admit(fix(t))
    b = SlowSampler()
    b.restore(orjson.loads(orjson.dumps(a.snapshot())))
    tail = [fix(t) for t in (100, 120, 121, 180)]
    assert [a.admit(f) for f in tail] == [b.admit(f) for f in tail]


@pytest.mark.parametrize("kwargs", [{"interval_ms": 0}, {"max_sog_kn": -1.0}])
def test_bad_config_is_refused(kwargs: dict[str, float]) -> None:
    with pytest.raises(ValueError, match=">="):
        SlowSampler(**kwargs)  # type: ignore[arg-type]


# ---------------------------------------------------------------------- inside the processor


def drive(p: ShardProcessor, fixes: list[PositionReport]) -> Effects:
    out = Effects()
    for f in fixes:
        p.on_position(f, out)
    p.on_watermark(fixes[-1].ts_ms + 10 * 60_000, out)  # flush the reorder buffer
    return out


def test_processor_forwards_accepted_slow_fixes_and_they_are_not_database_writes() -> None:
    fixes = [fix(t) for t in range(0, 300, 20)]
    out = drive(ShardProcessor(ProcessorConfig()), fixes)
    assert [r.ts_ms // 1000 for r in out.slow] == [0, 60, 120, 180, 240]
    only_slow = Effects(slow=list(out.slow))
    assert not only_slow  # forwarding alone never opens a database transaction


def test_processor_does_not_forward_fast_vessels() -> None:
    out = drive(ShardProcessor(ProcessorConfig()), [fix(t, sog=12.0) for t in range(0, 300, 20)])
    assert out.slow == []


def test_processor_restart_from_a_snapshot_forwards_the_same_samples() -> None:
    fixes = [fix(t) for t in range(0, 600, 20)]
    whole = drive(ShardProcessor(ProcessorConfig()), fixes)

    first = ShardProcessor(ProcessorConfig())
    out_a = Effects()
    for f in fixes[:15]:
        first.on_position(f, out_a)
    second = ShardProcessor(ProcessorConfig())
    second.restore(orjson.loads(orjson.dumps(first.snapshot())))
    out_b = Effects()
    for f in fixes[15:]:
        second.on_position(f, out_b)
    second.on_watermark(fixes[-1].ts_ms + 10 * 60_000, out_b)
    assert out_a.slow + out_b.slow == whole.slow


def test_processor_config_changes_the_interval_and_the_speed_limit() -> None:
    cfg = ProcessorConfig(slow_interval_ms=30_000, slow_max_sog_kn=1.0)
    out = drive(ShardProcessor(cfg), [fix(t, sog=0.9) for t in range(0, 100, 10)])
    assert [r.ts_ms // 1000 for r in out.slow] == [0, 30, 60, 90]
    assert drive(ShardProcessor(cfg), [fix(t, sog=1.5) for t in range(0, 100, 10)]).slow == []
