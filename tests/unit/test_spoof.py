"""Slice 2.2 "done when": glitch != teleport, and the HSC threshold."""

from collections import defaultdict

import pytest
from hypothesis import given, settings
from hypothesis import strategies as st

from darkwake.detectors.spoof import (
    Accepted,
    Glitch,
    SpoofConfig,
    SpoofDetector,
    SpoofOutput,
    Teleport,
    Unresolved,
)
from darkwake.domain.models import PositionReport, ShipCategory

MMSI = 219_000_001
KM_PER_DEG_LAT = 111.195
NM_KM = 1.852


def fix(
    t_s: int,
    north_km: float = 0.0,
    mmsi: int = MMSI,
    category: ShipCategory = ShipCategory.CARGO,
) -> PositionReport:
    """A fix ``t_s`` seconds in, ``north_km`` north of (57, 10): the maths is one axis."""
    return PositionReport(
        mmsi=mmsi,
        ts_ms=t_s * 1000,
        lat=57.0 + north_km / KM_PER_DEG_LAT,
        lon=10.0,
        ship_category=category,
        source="test",
    )


def run(fixes: list[PositionReport], config: SpoofConfig | None = None) -> list[SpoofOutput]:
    detector = SpoofDetector(config)
    out: list[SpoofOutput] = []
    for f in fixes:
        out.extend(detector.on_fix(f))
    return out


def kinds(out: list[SpoofOutput]) -> list[str]:
    return [type(o).__name__ for o in out]


def accepted_ts(out: list[SpoofOutput]) -> list[int]:
    return [o.report.ts_ms // 1000 for o in out if isinstance(o, Accepted)]


# ------------------------------------------------------------ glitch vs teleport


def test_normal_track_is_all_accepted() -> None:
    out = run([fix(0), fix(10, 0.1), fix(20, 0.2)])
    assert kinds(out) == ["Accepted"] * 3


def test_single_outlier_is_a_glitch_not_a_teleport() -> None:
    # p2 is 200 km away 10 s later; p3 is back by p1. The vessel never left.
    out = run([fix(0), fix(10, 200), fix(20, 0.1)])
    assert kinds(out) == ["Accepted", "Glitch", "Accepted"]
    glitch = out[1]
    assert isinstance(glitch, Glitch)
    assert glitch.report.ts_ms == 10_000
    assert glitch.anchor.ts_ms == 0
    assert glitch.jump.distance_km == pytest.approx(200, rel=0.01)
    assert accepted_ts(out) == [0, 20]  # the outlier is not in the track


def test_real_teleport_is_confirmed_by_the_next_fix() -> None:
    out = run([fix(0), fix(10, 200), fix(20, 200.1)])
    assert kinds(out) == ["Accepted", "Teleport", "Accepted", "Accepted"]
    teleports = [o for o in out if isinstance(o, Teleport)]
    assert len(teleports) == 1
    t = teleports[0]
    assert (t.from_fix.ts_ms, t.to_fix.ts_ms) == (0, 10_000)
    assert t.jump.distance_km == pytest.approx(200, rel=0.01)
    assert t.jump.implied_kn == pytest.approx(200 / NM_KM / (10 / 3600), rel=0.01)
    assert t.held_fixes == 2
    assert t.score == 1.0  # ~38,900 kn is far beyond 3 * 50
    assert accepted_ts(out) == [0, 10, 20]  # the new location is the track now


def test_nothing_is_emitted_while_a_jump_is_held() -> None:
    d = SpoofDetector()
    assert kinds(d.on_fix(fix(0))) == ["Accepted"]
    assert d.on_fix(fix(10, 200)) == []
    assert d.held == 1


def test_neither_plausible_waits_then_resolves_as_teleport_at_the_limit() -> None:
    # p3 is 200 km from p1 *and* 200 km from p2, p4 likewise: nothing ever confirms.
    out = run([fix(0), fix(10, 200), fix(20, 400), fix(30, 600)])
    assert kinds(out) == ["Accepted", "Teleport", "Accepted", "Accepted", "Accepted"]
    teleport = out[1]
    assert isinstance(teleport, Teleport)
    assert teleport.held_fixes == 3
    assert accepted_ts(out) == [0, 10, 20, 30]


def test_one_fix_lookahead_cannot_undo_a_confirmed_teleport() -> None:
    # p3 (200.05) is plausible from p2, so the teleport is confirmed at t=20. The return
    # at t=30 is then a fresh jump from the new place, held and undecided: a documented
    # limit of confirming with one fix.
    d = SpoofDetector()
    out = [o for f in [fix(0), fix(10, 200), fix(20, 200.05), fix(30, 0.2)] for o in d.on_fix(f)]
    assert kinds(out) == ["Accepted", "Teleport", "Accepted", "Accepted"]
    assert d.held == 1


def test_outlier_pair_before_return_is_glitches_when_not_mutually_consistent() -> None:
    # Two wild fixes, each far from the other, then home again: both are glitches.
    out = run([fix(0), fix(10, 200), fix(20, -300), fix(30, 0.2)])
    assert kinds(out) == ["Accepted", "Glitch", "Glitch", "Accepted"]
    assert accepted_ts(out) == [0, 30]


# ------------------------------------------------------------ thresholds


@pytest.mark.parametrize(
    ("category", "speed_kn", "is_jump"),
    [
        (ShipCategory.CARGO, 49.0, False),
        (ShipCategory.CARGO, 51.0, True),
        (ShipCategory.HSC, 51.0, False),  # fine for a fast ferry
        (ShipCategory.HSC, 69.0, False),
        (ShipCategory.HSC, 71.0, True),
    ],
)
def test_speed_threshold_depends_on_ship_category(
    category: ShipCategory, speed_kn: float, is_jump: bool
) -> None:
    km = speed_kn * NM_KM * (1 / 6)  # ten minutes
    d = SpoofDetector()
    d.on_fix(fix(0, category=category))
    out = d.on_fix(fix(600, km, category=category))
    assert (out == []) is is_jump  # a jump is held; a plausible fix is accepted


def test_the_category_that_counts_is_the_new_fixs() -> None:
    d = SpoofDetector()
    d.on_fix(fix(0, category=ShipCategory.HSC))
    out = d.on_fix(fix(600, 60 * NM_KM / 6, category=ShipCategory.CARGO))
    assert out == []  # 60 kn is a jump for a cargo ship


@pytest.mark.parametrize(
    ("north_km", "dt_s", "is_jump"),
    [
        (0.9, 1, False),  # 3,000+ kn on paper, but under 1 km: GPS noise, not a teleport
        (0.999, 1, False),  # at the floor, not above it
        (1.1, 1, True),
        (100.0, 3 * 3600, False),  # a 3 h gap and 100 km is 18 kn
        (100.0, 3600, True),  # the same distance in 1 h is 54 kn
    ],
)
def test_distance_floor_and_time_scale(north_km: float, dt_s: int, is_jump: bool) -> None:
    d = SpoofDetector()
    d.on_fix(fix(0))
    assert (d.on_fix(fix(dt_s, north_km)) == []) is is_jump


def test_zero_or_negative_dt_is_never_a_jump() -> None:
    d = SpoofDetector()
    d.on_fix(fix(10))
    assert kinds(d.on_fix(fix(10, 500))) == ["Accepted"]  # dedupe's job, not ours


def test_config_is_validated() -> None:
    with pytest.raises(ValueError, match="confirm_max_fixes"):
        SpoofConfig(confirm_max_fixes=0)
    with pytest.raises(ValueError, match="positive"):
        SpoofConfig(vmax_kn=0)


# ------------------------------------------------------------ ablation: confirmation off


def test_without_confirmation_a_glitch_becomes_two_false_teleports() -> None:
    fixes = [fix(0), fix(10, 200), fix(20, 0.1)]
    on = run(fixes)
    off = run(fixes, SpoofConfig(confirmation=False))
    assert sum(isinstance(o, Teleport) for o in on) == 0
    assert sum(isinstance(o, Teleport) for o in off) == 2  # out and back: the §8 ablation
    assert accepted_ts(off) == [0, 10, 20]


# ------------------------------------------------------------ vessels and end of input


def test_vessels_are_independent() -> None:
    other = 257_000_002
    d = SpoofDetector()
    d.on_fix(fix(0))
    d.on_fix(fix(0, 500, mmsi=other))  # first fix of another vessel: nothing to compare to
    assert d.on_fix(fix(10, 200)) == []  # held for MMSI
    assert kinds(d.on_fix(fix(10, 500.1, mmsi=other))) == ["Accepted"]
    assert d.held == 1


def test_drain_reports_what_could_not_be_decided() -> None:
    d = SpoofDetector()
    d.on_fix(fix(0))
    d.on_fix(fix(10, 200))
    out = d.drain()
    assert [type(o) for o in out] == [Unresolved]
    assert d.held == 0
    assert d.stats.unresolved == 1
    assert d.drain() == []


def test_stats() -> None:
    d = SpoofDetector()
    for f in [fix(0), fix(10, 200), fix(20, 0.1), fix(30, 0.2)]:
        d.on_fix(f)
    assert (d.stats.accepted, d.stats.glitches, d.stats.teleports) == (3, 1, 0)


# ------------------------------------------------------------ properties


@st.composite
def tracks(draw: st.DrawFn) -> list[PositionReport]:
    """Interleaved vessels, each a slow walk with random wild jumps; times strictly rise."""
    out: list[PositionReport] = []
    for mmsi in (219_000_001, 219_000_002, 257_000_003):
        n = draw(st.integers(1, 25))
        t = 0
        north = 0.0
        for _ in range(n):
            t += draw(st.integers(1, 600))
            north += draw(st.floats(-0.5, 0.5))
            wild = draw(st.sampled_from([0, 0, 0, 1, 2]))
            out.append(fix(t, north + (draw(st.floats(-800, 800)) if wild else 0.0), mmsi=mmsi))
    return sorted(out, key=lambda f: (f.ts_ms, f.mmsi))


@settings(max_examples=200)
@given(tracks(), st.booleans(), st.integers(1, 4))
def test_every_fix_is_accounted_for_once_and_accepted_fixes_stay_ordered(
    fixes: list[PositionReport], confirmation: bool, max_fixes: int
) -> None:
    d = SpoofDetector(SpoofConfig(confirmation=confirmation, confirm_max_fixes=max_fixes))
    out: list[SpoofOutput] = []
    for f in fixes:
        out.extend(d.on_fix(f))
    out.extend(d.drain())

    fate: dict[tuple[int, int], int] = defaultdict(int)
    for o in out:
        if isinstance(o, Accepted | Glitch | Unresolved):
            fate[(o.report.mmsi, o.report.ts_ms)] += 1
    assert all(fate[(f.mmsi, f.ts_ms)] == 1 for f in fixes)  # exactly one fate each
    assert len(fate) == len(fixes)

    per_vessel: dict[int, list[int]] = defaultdict(list)
    for o in out:
        if isinstance(o, Accepted):
            per_vessel[o.report.mmsi].append(o.report.ts_ms)
    assert all(ts == sorted(ts) for ts in per_vessel.values())

    for o in out:
        if isinstance(o, Teleport):
            assert o.jump.implied_kn > o.jump.vmax_kn
            assert o.jump.distance_km > d.config.min_jump_km
            assert 0 < o.score <= 1
