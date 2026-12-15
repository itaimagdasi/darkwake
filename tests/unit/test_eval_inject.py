"""Injection (DESIGN §8): where anomalies are planted, and what the rows then say."""

import csv
import io
from collections import Counter
from dataclasses import replace

import pytest

from darkwake.detectors.gap import BBox
from darkwake.domain.events import AnomalyType
from darkwake.domain.geo import haversine_km
from darkwake.domain.models import PositionReport
from darkwake.eval.inject import Disorder, inject_rows
from darkwake.eval.plan import InjectConfig, Plan, build_timelines, plan_injections
from darkwake.eval.truth import DECOY_GLITCH, DECOY_SHORT_STAY, DECOY_WIDE_STAY, GroundTruth
from darkwake.ingest.dma_csv import Rejected, read_dma_csv
from eval_world import ANCHORED, COLS, MOVERS, T0, lines

BBOX = BBox(9.5, 55.3, 12.8, 58.2)
CFG = InjectConfig(
    gaps=5, teleports=5, glitches=5, rendezvous=3, short_stays=2, wide_stays=2, bbox=BBOX
)


def clean_reports() -> list[PositionReport]:
    return [r for r in read_dma_csv(lines()) if not isinstance(r, Rejected)]


@pytest.fixture(scope="module")
def plan() -> Plan:
    return plan_injections(build_timelines(clean_reports()), CFG, seed=42)


_CACHE: dict[tuple[int, Disorder | None], list[PositionReport]] = {}


def injected(plan: Plan, disorder: Disorder | None = None) -> list[PositionReport]:
    cached = _CACHE.get((id(plan), disorder))
    if cached is not None:
        return cached
    text = io.StringIO()
    csv.writer(text, lineterminator="\n").writerows(inject_rows(lines(), plan, disorder))
    parsed = [
        r
        for r in read_dma_csv(text.getvalue().splitlines(keepends=True))
        if isinstance(r, PositionReport)
    ]
    _CACHE[(id(plan), disorder)] = parsed
    return parsed


def test_everything_asked_for_is_placed(plan: Plan) -> None:
    assert plan.placed == plan.requested


def test_same_seed_same_plan_other_seed_other_plan(plan: Plan) -> None:
    timelines = build_timelines(clean_reports())
    assert plan_injections(timelines, CFG, seed=42) == plan
    assert plan_injections(timelines, CFG, seed=43) != plan


def test_one_injection_per_vessel(plan: Plan) -> None:
    vessels = (
        [c.mmsi for c in plan.cuts] + [s.mmsi for s in plan.shifts] + [s.host for s in plan.stays]
    )
    assert len(vessels) == len(set(vessels))


def test_stays_use_anchored_hosts_and_reserved_synthetic_vessels(plan: Plan) -> None:
    assert {s.host for s in plan.stays} <= set(ANCHORED)
    assert all(s.b >= 299_000_000 for s in plan.stays)
    assert {c.mmsi for c in plan.cuts} <= set(MOVERS)


def test_real_mmsi_in_the_synthetic_range_is_refused() -> None:
    reports = clean_reports()
    clash = reports[0].model_copy(update={"mmsi": 299_000_005})
    with pytest.raises(ValueError, match="reserved synthetic range"):
        plan_injections(build_timelines([*reports, clash]), CFG, seed=1)


def test_truth_lists_targets_and_decoys(plan: Plan) -> None:
    truth = plan.truth()
    counts = Counter((i.type, i.decoy) for i in truth.items)
    assert counts == {
        (AnomalyType.DARK_GAP, None): 5,
        (AnomalyType.TELEPORT, None): 5,
        (AnomalyType.TELEPORT, DECOY_GLITCH): 5,
        (AnomalyType.RENDEZVOUS, None): 3,
        (AnomalyType.RENDEZVOUS, DECOY_SHORT_STAY): 2,
        (AnomalyType.RENDEZVOUS, DECOY_WIDE_STAY): 2,
    }
    assert GroundTruth.from_json(truth.to_json()) == truth  # survives its JSON file


def test_gap_target_is_a_silence_of_35_to_180_minutes(plan: Plan) -> None:
    clean = build_timelines(clean_reports())
    after = build_timelines(injected(plan))
    for cut in plan.cuts:
        assert cut.resume_ts_ms - cut.last_ts_ms >= 35 * 60_000
        assert cut.resume_ts_ms - cut.last_ts_ms <= 181 * 60_000
        ts = set(after[cut.mmsi].ts)
        assert cut.last_ts_ms in ts
        assert cut.resume_ts_ms in ts
        assert not any(cut.last_ts_ms < t < cut.resume_ts_ms for t in ts)
        assert len(after[cut.mmsi]) < len(clean[cut.mmsi])


def test_teleport_moves_every_later_fix_and_glitch_only_one(plan: Plan) -> None:
    clean = build_timelines(clean_reports())
    after = build_timelines(injected(plan))
    for s in plan.shifts:
        a, b = clean[s.mmsi], after[s.mmsi]
        assert list(a.ts) == list(b.ts)  # nothing added or removed
        moved = [haversine_km(a.lat[i], a.lon[i], b.lat[i], b.lon[i]) > 1.0 for i in range(len(a))]
        first = list(a.ts).index(s.at_ms)
        assert not any(moved[:first])
        if s.single:
            assert (
                30.0 * 0.98
                <= haversine_km(a.lat[first], a.lon[first], b.lat[first], b.lon[first])
                <= 100.0 * 1.02
            )
            assert sum(moved) == 1
        else:
            assert all(moved[first:])
            assert (
                20.0 * 0.98
                <= haversine_km(a.lat[first], a.lon[first], b.lat[first], b.lon[first])
                <= 200.0 * 1.02
            )


def test_synthetic_vessel_holds_its_distance_from_the_host(plan: Plan) -> None:
    after = build_timelines(injected(plan))
    for stay in plan.stays:
        host, b = after[stay.host], after[stay.b]
        during = [i for i, t in enumerate(b.ts) if stay.start_ms <= t <= stay.end_ms]
        assert during
        for i in during:
            h = max(j for j, t in enumerate(host.ts) if t <= b.ts[i])
            d_m = haversine_km(host.lat[h], host.lon[h], b.lat[i], b.lon[i]) * 1000
            if stay.decoy == DECOY_WIDE_STAY:
                assert 690 <= d_m <= 710
            else:
                assert 195 <= d_m <= 405
            assert b.sog[i] < 1.0  # slow: the tracker will forward it
        minutes = (stay.end_ms - stay.start_ms) / 60_000
        assert (20 <= minutes <= 45) if stay.decoy == DECOY_SHORT_STAY else (70 <= minutes <= 180)


def test_untouched_vessels_are_byte_identical(plan: Plan) -> None:
    touched = (
        {c.mmsi for c in plan.cuts} | {s.mmsi for s in plan.shifts} | {s.host for s in plan.stays}
    )

    def rows_of(source: list[str]) -> list[str]:
        return [
            ln
            for ln in source
            if ln.split(",")[COLS.mmsi].isdigit() and int(ln.split(",")[COLS.mmsi]) not in touched
        ]

    text = io.StringIO()
    csv.writer(text, lineterminator="\n").writerows(inject_rows(lines(), plan))
    out_lines = text.getvalue().splitlines(keepends=True)
    synthetic = {s.b for s in plan.stays}
    kept = [ln for ln in rows_of(out_lines) if int(ln.split(",")[COLS.mmsi]) not in synthetic]
    assert kept == rows_of(list(lines()))


def test_injected_rows_parse_back_to_what_was_planned(plan: Plan) -> None:
    b_fixes = [r for r in injected(plan) if r.mmsi >= 299_000_000]
    assert len(b_fixes) == len(plan.synthetic)
    for got, want in zip(
        sorted(b_fixes, key=lambda r: (r.ts_ms, r.mmsi)), plan.synthetic, strict=True
    ):
        assert (got.mmsi, got.ts_ms) == (want.mmsi, want.ts_ms)
        assert got.lat == pytest.approx(want.lat, abs=1e-6)
        assert got.nav_status == want.nav_status
        assert got.ship_category == want.ship_category


def test_no_disorder_means_time_order(plan: Plan) -> None:
    ts = [r.ts_ms for r in injected(plan)]
    assert ts == sorted(ts)


def test_disorder_moves_rows_by_at_most_the_jitter_and_adds_only_copies(plan: Plan) -> None:
    ordered = injected(plan)
    shuffled = injected(plan, Disorder(seed=1))
    assert set(shuffled) == set(ordered)  # same fixes; only copies are added
    assert 0.02 < (len(shuffled) - len(ordered)) / len(ordered) < 0.04  # ~3 % duplicated
    newest = 0
    worst = 0
    out_of_order = 0
    for r in shuffled:
        if r.ts_ms < newest:
            out_of_order += 1
        newest = max(newest, r.ts_ms)
        worst = max(worst, newest - r.ts_ms)
    assert 0 < worst <= 2 * 30_000 + 5_000  # a row +30 s behind one that is 30 s early (+ dup 5 s)
    assert out_of_order > 0
    assert shuffled != ordered
    # and the disorder itself is reproducible
    assert injected(plan, Disorder(seed=1)) == shuffled
    assert injected(plan, replace(Disorder(seed=1), seed=2)) != shuffled


def test_world_starts_where_the_scenarios_do() -> None:
    assert clean_reports()[0].ts_ms == T0
