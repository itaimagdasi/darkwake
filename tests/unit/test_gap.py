"""Slice 2.4 "done when": open fires on the watermark, close computes displacement."""

import pytest
from hypothesis import given, settings
from hypothesis import strategies as st

from darkwake.detectors.gap import (
    BBox,
    Coverage,
    GapClosed,
    GapConfig,
    GapDetector,
    GapOpened,
    GapOutput,
    Ineligible,
)
from darkwake.domain.models import NavStatus, PositionReport

MMSI = 219_000_001
KM_PER_DEG_LAT = 111.195
GAP_S = 30 * 60
CFG = GapConfig()


def fix(
    t_s: int,
    north_km: float = 0.0,
    mmsi: int = MMSI,
    sog: float | None = 10.0,
    nav: NavStatus = NavStatus.UNDER_WAY_USING_ENGINE,
) -> PositionReport:
    """A fix ``t_s`` seconds in, ``north_km`` north of (57, 10)."""
    return PositionReport(
        mmsi=mmsi,
        ts_ms=t_s * 1000,
        lat=57.0 + north_km / KM_PER_DEG_LAT,
        lon=10.0,
        sog_kn=sog,
        nav_status=nav,
        source="test",
    )


def established(detector: GapDetector, n: int = 12, mmsi: int = MMSI) -> int:
    """Feed ``n`` fixes a minute apart; returns the last timestamp in seconds."""
    for i in range(n):
        assert detector.on_fix(fix(i * 60, mmsi=mmsi)) == []
    return (n - 1) * 60


# ------------------------------------------------------------------ open on watermark


def test_open_fires_when_the_watermark_passes_the_deadline() -> None:
    d = GapDetector()
    last = established(d)
    deadline_ms = (last + GAP_S) * 1000

    assert d.on_watermark(deadline_ms - 1) == []  # not yet: still within T_GAP
    out = d.on_watermark(deadline_ms)  # inclusive, like the reorder buffer's release

    assert len(out) == 1
    opened = out[0]
    assert isinstance(opened, GapOpened)
    assert opened.last.ts_ms == last * 1000  # at the last *known* position
    assert opened.deadline_ms == deadline_ms
    assert d.open_gaps == 1
    assert d.on_watermark(deadline_ms * 10) == []  # fires once


def test_a_newer_fix_pushes_the_deadline_out() -> None:
    d = GapDetector()
    last = established(d)
    d.on_fix(fix(last + 20 * 60))  # back after 20 min: no gap
    old_deadline = (last + GAP_S) * 1000
    assert d.on_watermark(old_deadline) == []  # the stale deadline is discarded
    assert d.on_watermark((last + 20 * 60 + GAP_S) * 1000 - 1) == []
    assert len(d.on_watermark((last + 20 * 60 + GAP_S) * 1000)) == 1


def test_nothing_fires_without_a_watermark() -> None:
    d = GapDetector()
    established(d)
    assert d.open_gaps == 0
    assert d.armed == 1


def test_one_open_per_silent_vessel_in_mmsi_order() -> None:
    d = GapDetector()
    for mmsi in (219_000_009, 219_000_002, 219_000_005):
        established(d, mmsi=mmsi)
    out = d.on_watermark(10**9)
    assert [o.last.mmsi for o in out if isinstance(o, GapOpened)] == [
        219_000_002,
        219_000_005,
        219_000_009,
    ]


# ------------------------------------------------------------------ close + displacement


def test_close_measures_duration_displacement_and_implied_speed() -> None:
    d = GapDetector()
    last = established(d)
    d.on_watermark((last + GAP_S) * 1000)

    out = d.on_fix(fix(last + 3600, north_km=18.52))  # 1 h later, 10 nm north

    assert len(out) == 1
    closed = out[0]
    assert isinstance(closed, GapClosed)
    assert closed.duration_ms == 3600 * 1000
    assert closed.displacement_km == pytest.approx(18.52, rel=0.001)
    assert closed.implied_kn == pytest.approx(10.0, rel=0.001)
    assert closed.from_fix.ts_ms == last * 1000
    assert closed.to_fix.ts_ms == (last + 3600) * 1000
    assert d.open_gaps == 0
    assert d.stats.closed == 1


def test_returning_to_the_same_spot_has_zero_displacement() -> None:
    d = GapDetector()
    last = established(d)
    d.on_watermark(10**9)
    (closed,) = d.on_fix(fix(last + 7200))
    assert isinstance(closed, GapClosed)
    assert closed.displacement_km == 0.0
    assert closed.implied_kn == 0.0


def test_score_grows_with_duration_and_is_capped() -> None:
    d = GapDetector()
    last = established(d)
    (opened,) = d.on_watermark(10**9)
    assert isinstance(opened, GapOpened)
    assert opened.score == pytest.approx(0.25)  # exactly T_GAP long: 1/4
    (closed,) = d.on_fix(fix(last + 2 * GAP_S))  # twice the threshold
    assert isinstance(closed, GapClosed)
    assert closed.score == pytest.approx(0.5)

    d2 = GapDetector()
    last = established(d2)
    d2.on_watermark(10**9)
    (long_gap,) = d2.on_fix(fix(last + 10 * GAP_S))
    assert isinstance(long_gap, GapClosed)
    assert long_gap.score == 1.0


# ------------------------------------------------------------------ determinism (P3)


def test_a_fix_past_its_own_deadline_opens_the_gap_without_a_watermark_call() -> None:
    d = GapDetector()
    last = established(d)
    out = d.on_fix(fix(last + 3600))
    assert [type(o) for o in out] == [GapOpened, GapClosed]
    opened = out[0]
    assert isinstance(opened, GapOpened)
    assert opened.deadline_ms == (last + GAP_S) * 1000  # opened at the deadline, not "now"


def test_a_fix_exactly_at_the_deadline_is_a_gap() -> None:
    d = GapDetector()
    last = established(d)
    out = d.on_fix(fix(last + GAP_S))
    assert [type(o) for o in out] == [GapOpened, GapClosed]


def test_watermark_after_the_self_open_does_not_open_twice() -> None:
    d = GapDetector()
    last = established(d)
    d.on_fix(fix(last + 3600))
    assert d.on_watermark(10**12) == []  # already opened (and closed) by the fix itself
    assert d.stats.opened == 1


@settings(max_examples=60, deadline=None)
@given(
    steps=st.lists(
        st.tuples(st.integers(0, 1), st.sampled_from([30, 60, 90, 1500, 1900, 4000])),
        min_size=24,
        max_size=60,
    )
)
def test_events_do_not_depend_on_when_the_watermark_is_reported(
    steps: list[tuple[int, int]],
) -> None:
    """Same fixes, watermark reported after every fix vs. once at the very end."""
    fixes: list[PositionReport] = []
    now = [0, 0]
    for vessel, dt in steps:
        now[vessel] += dt
        fixes.append(fix(now[vessel], mmsi=MMSI + vessel))
    fixes.sort(key=lambda f: (f.ts_ms, f.mmsi))  # what the reorder buffer would release

    eager, lazy = GapDetector(), GapDetector()
    out_eager: list[GapOutput] = []
    out_lazy: list[GapOutput] = []
    for f in fixes:
        out_eager += eager.on_fix(f)
        out_eager += eager.on_watermark(f.ts_ms)
        out_lazy += lazy.on_fix(f)
    out_lazy += lazy.on_watermark(10**12)
    out_eager += eager.on_watermark(10**12)

    assert sorted(map(repr, out_eager)) == sorted(map(repr, out_lazy))


# ------------------------------------------------------------------ eligibility rules


def armed_after(
    fixes: list[PositionReport], config: GapConfig | None = None, coverage: Coverage | None = None
) -> tuple[GapDetector, bool]:
    d = GapDetector(config, coverage)
    for f in fixes:
        d.on_fix(f)
    return d, bool(d.on_watermark(10**12))


def track(
    n: int = 12, sog: float | None = 10.0, nav: NavStatus = NavStatus.UNDER_WAY_USING_ENGINE
) -> list[PositionReport]:
    """``n`` fixes a minute apart; the *last* one carries the overrides."""
    base = [fix(i * 60) for i in range(n - 1)]
    return [*base, fix((n - 1) * 60, sog=sog, nav=nav)]


def test_a_plain_moving_vessel_is_eligible() -> None:
    d, opened = armed_after(track())
    assert opened
    # Only the first nine fixes (no established track yet) were ruled out.
    assert d.stats.ineligible == {Ineligible.NOT_ESTABLISHED: 9}
    assert d.stats.armed == 3


def test_too_few_fixes_is_not_an_established_track() -> None:
    d, opened = armed_after(track(9))
    assert not opened
    assert d.stats.ineligible[Ineligible.NOT_ESTABLISHED] == 9  # every fix, none established


def test_ten_fixes_spread_over_more_than_an_hour_is_not_established() -> None:
    sparse = [fix(i * 481) for i in range(10)]  # 9 * 481 s = 72 min
    d, opened = armed_after(sparse)
    assert not opened
    assert d.stats.ineligible[Ineligible.NOT_ESTABLISHED] == 10


def test_ten_fixes_in_exactly_an_hour_is_established() -> None:
    _, opened = armed_after([fix(i * 400) for i in range(10)])  # 9 * 400 s = 60 min
    assert opened


@pytest.mark.parametrize(
    ("sog", "nav", "reason"),
    [
        (1.9, NavStatus.UNDER_WAY_USING_ENGINE, Ineligible.SLOW_OR_UNKNOWN_SPEED),
        (None, NavStatus.UNDER_WAY_USING_ENGINE, Ineligible.SLOW_OR_UNKNOWN_SPEED),
        (10.0, NavStatus.AT_ANCHOR, Ineligible.ANCHORED_OR_MOORED),
        (10.0, NavStatus.MOORED, Ineligible.ANCHORED_OR_MOORED),
    ],
)
def test_last_fix_rules_remove_slow_and_anchored_vessels(
    sog: float | None, nav: NavStatus, reason: Ineligible
) -> None:
    d, opened = armed_after(track(sog=sog, nav=nav))
    assert not opened
    assert d.stats.ineligible == {Ineligible.NOT_ESTABLISHED: 9, reason: 1}


def test_exactly_the_minimum_speed_is_eligible() -> None:
    _, opened = armed_after(track(sog=2.0))
    assert opened


def test_a_vessel_that_slows_down_before_going_quiet_is_not_a_gap() -> None:
    """The deadline is armed by the *last* fix: a late slow fix cancels the earlier one."""
    fixes = [*track(), fix(12 * 60, sog=0.3)]
    d, opened = armed_after(fixes)
    assert not opened
    assert d.armed == 0  # cancelled, not merely stale


class StubCoverage:
    def __init__(self, value: float) -> None:
        self.value = value

    def confidence(self, lat: float, lon: float) -> float:
        return self.value


def test_low_coverage_removes_the_vessel() -> None:
    d, opened = armed_after(track(), coverage=StubCoverage(0.49))
    assert not opened
    assert d.stats.ineligible[Ineligible.LOW_COVERAGE] == 3  # fixes 10..12 reach the rule


def test_coverage_exactly_at_the_minimum_is_eligible_and_scales_the_score() -> None:
    d = GapDetector(coverage=StubCoverage(0.5))
    for f in track():
        d.on_fix(f)
    (opened,) = d.on_watermark(10**12)
    assert isinstance(opened, GapOpened)
    assert opened.confidence == 0.5
    assert opened.score == pytest.approx(0.125)


def test_coverage_mask_off_ablation_ignores_the_mask() -> None:
    _, opened = armed_after(track(), GapConfig(use_coverage=False), coverage=StubCoverage(0.0))
    assert opened


BOX = BBox(min_lon=9.0, min_lat=56.0, max_lon=11.0, max_lat=58.0)  # fix() sits at (57, 10)


def test_edge_distance_is_measured_to_the_nearest_side() -> None:
    km_per_deg_lon = 111.195 * 0.5446  # cos(57 deg)
    assert BOX.edge_distance_km(57.0, 10.0) == pytest.approx(km_per_deg_lon, rel=0.001)  # lon wins
    assert BOX.edge_distance_km(57.0, 10.9) == pytest.approx(0.1 * km_per_deg_lon, rel=0.001)
    assert BOX.edge_distance_km(56.1, 10.0) == pytest.approx(0.1 * 111.195, rel=0.001)  # lat wins
    assert BOX.edge_distance_km(55.9, 10.0) < 0  # outside


@pytest.mark.parametrize(
    ("edge_margin_km", "eligible"),
    [(10.0, True), (100.0, False)],  # the fix is ~60.6 km from the nearest edge
)
def test_fixes_near_the_replay_edge_are_removed(edge_margin_km: float, eligible: bool) -> None:
    d, opened = armed_after(track(), GapConfig(bbox=BOX, edge_margin_km=edge_margin_km))
    assert opened is eligible
    if not eligible:
        assert d.stats.ineligible[Ineligible.NEAR_EDGE] == 3


def test_without_a_bbox_there_is_no_edge_rule() -> None:
    _, opened = armed_after(track(), GapConfig(bbox=None, edge_margin_km=10_000))
    assert opened


# ------------------------------------------------------------------ after the gap


def test_track_must_be_re_established_after_a_gap() -> None:
    d = GapDetector()
    last = established(d)
    d.on_fix(fix(last + 3600))  # reappears: opens + closes, state continues
    assert d.armed == 0  # the last 10 fixes now span > 1 h
    t = last + 3600
    for i in range(1, 9):  # fixes 2..9 after the gap: the 10 newest still span the gap
        d.on_fix(fix(t + i * 60))
        assert d.armed == 0
    d.on_fix(fix(t + 9 * 60))  # the 10th new fix: all 10 newest are within the hour again
    assert d.armed == 1


def test_a_second_gap_after_recovery_opens_again() -> None:
    d = GapDetector()
    last = established(d)
    d.on_fix(fix(last + 3600))
    t = last + 3600
    for i in range(1, 15):
        d.on_fix(fix(t + i * 60))
    out = d.on_watermark(10**12)
    assert [type(o) for o in out] == [GapOpened]
    assert d.stats.opened == 2


def test_out_of_order_fix_is_ignored_and_counted() -> None:
    d = GapDetector()
    last = established(d)
    assert d.on_fix(fix(last - 5)) == []
    assert d.on_fix(fix(last)) == []  # equal time: also not newer
    assert d.stats.out_of_order == 2


def test_config_validation() -> None:
    with pytest.raises(ValueError, match="gap_ms"):
        GapConfig(gap_ms=0)
    with pytest.raises(ValueError, match="coverage_min"):
        GapConfig(coverage_min=1.5)
    with pytest.raises(ValueError, match="bbox"):
        BBox(min_lon=1, min_lat=1, max_lon=1, max_lat=2)


def test_lazy_deletion_keeps_the_heap_bounded_by_the_deadline_window() -> None:
    """Stale deadlines are dropped as the watermark passes them, not kept forever."""
    d = GapDetector()
    for i in range(200):  # 200 minutes of one vessel reporting every minute
        d.on_fix(fix(i * 60))
        d.on_watermark(i * 60 * 1000)
    assert d.armed == 1
    # A deadline is 30 min out, so at most ~30 superseded entries are still waiting.
    assert d.heap_entries <= 32  # (well under the compaction floor: this is the lazy part)


# ------------------------------------------------------------------ deferred deadlines (2.5)


def test_deferred_vessel_keeps_its_deadline_and_others_fire_on_time() -> None:
    d = GapDetector()
    other = MMSI + 1
    last = established(d)
    established(d, mmsi=other)
    deadline_ms = (last + GAP_S) * 1000

    out = d.on_watermark(deadline_ms + 60_000, held_since={MMSI: deadline_ms - 1})

    assert [o.last.mmsi for o in out if isinstance(o, GapOpened)] == [other]
    assert d.stats.deferred == 1
    later = d.on_watermark(deadline_ms + 120_000)  # the hold resolved without a fix
    assert [(o.last.mmsi, o.deadline_ms) for o in later if isinstance(o, GapOpened)] == [
        (MMSI, deadline_ms)  # the original deadline, not the time it finally fired
    ]
