"""The in-process engine, and the evaluation end to end (DESIGN §8).

The two scenario tests are the cross-check: the integration suite asserts these very event
sets against the real stack (Redis + Postgres), so the in-process harness agreeing with them
is what lets the evaluation skip the transport.
"""

import json
from pathlib import Path

import pytest

from darkwake.config import Settings
from darkwake.detectors.gap import BBox
from darkwake.domain.events import AnomalyStatus, AnomalyType
from darkwake.eval.inject import Disorder
from darkwake.eval.plan import InjectConfig
from darkwake.eval.report import (
    DEFAULT_BBOX,
    eval_settings,
    make_plan,
    render_table,
    run_b5,
    run_file,
    write_injected,
)
from darkwake.eval.run import (
    RunResult,
    messages_from_csv,
    result_from_json,
    result_to_json,
    run_messages,
)
from darkwake.eval.score import event_set_diff, score_all
from eval_world import lines
from rendezvous_scenario import PAIR_END, PAIR_START, A, B, rendezvous_scenario
from scenario import DARK, DARK_FOREVER, GLITCHY, HELD, JUMPER, scenario

T = AnomalyType
SETTINGS = Settings(_env_file=None)
CFG = InjectConfig(
    gaps=5,
    teleports=5,
    glitches=5,
    rendezvous=3,
    short_stays=2,
    wide_stays=2,
    bbox=BBox(*DEFAULT_BBOX),
)


def keys(result: RunResult) -> dict[str, str]:
    return {k: e.status.value for k, e in result.events.items()}


def test_scenario_gives_the_events_the_stack_is_tested_for() -> None:
    result = run_messages(scenario(), SETTINGS)
    by_type = {(e.type, e.mmsi): e for e in result.events.values()}
    assert by_type[(T.DARK_GAP, DARK)].status is AnomalyStatus.CLOSED
    assert by_type[(T.DARK_GAP, DARK_FOREVER)].status is AnomalyStatus.OPEN
    assert by_type[(T.DARK_GAP, HELD)].status is AnomalyStatus.CLOSED  # the spoof-hold case
    assert (T.TELEPORT, JUMPER) in by_type
    assert (T.TELEPORT, HELD) in by_type
    assert not any(e.mmsi == GLITCHY for e in result.events.values())  # a glitch is not an alert
    assert result.glitches == 1
    assert len(result.events) == 5


def test_rendezvous_scenario_gives_one_pair_opened_and_closed() -> None:
    result = run_messages(rendezvous_scenario(), SETTINGS)
    pairs = [e for e in result.events.values() if e.type is T.RENDEZVOUS]
    assert len(pairs) == 1
    (pair,) = pairs
    assert (pair.mmsi, pair.other_mmsi) == (A, B)
    assert (pair.status, pair.start_ts_ms, pair.end_ts_ms) == (
        AnomalyStatus.CLOSED,
        PAIR_START,
        PAIR_END,
    )


def test_a_gap_alert_comes_out_at_event_time_after_its_deadline() -> None:
    result = run_messages(scenario(), SETTINGS)
    gap = next(e for e in result.events.values() if e.type is T.DARK_GAP and e.mmsi == DARK_FOREVER)
    delay = result.emitted_at_ms[gap.key] - gap.start_ts_ms
    assert 30 * 60_000 <= delay <= 33 * 60_000  # T_GAP, then lateness and heartbeat granularity


def test_result_json_round_trip() -> None:
    result = run_messages(scenario(), SETTINGS)
    back = result_from_json(json.loads(json.dumps(result_to_json(result))))
    assert back.emitted_at_ms == result.emitted_at_ms
    assert event_set_diff(result.events, back.events) == ([], [], [])


@pytest.fixture(scope="module")
def world(tmp_path_factory: pytest.TempPathFactory) -> Path:
    path = tmp_path_factory.mktemp("world") / "clean.csv"
    path.write_text("".join(lines()), "utf-8")
    return path


def test_injected_run_finds_every_target_and_no_decoy(world: Path, tmp_path: Path) -> None:
    """The e2e of §10: inject into a clean replay, run the engine, recall must be 1.0."""
    settings = eval_settings(SETTINGS)
    clean = run_file(world, settings)
    assert clean.events == {}  # nothing is planted yet: nothing is found

    plan, meta = make_plan(world, CFG, seed=42)
    truth = plan.truth(meta)
    injected = tmp_path / "injected.csv"
    write_injected(world, plan, injected)
    result = run_file(injected, settings)
    scores = score_all(truth, result.events, result.emitted_at_ms)

    for t in (T.DARK_GAP, T.TELEPORT, T.RENDEZVOUS):
        s = scores[t]
        assert s.recall == 1.0, t
        assert s.precision == 1.0, t
        assert s.decoys_flagged == 0, t
    assert scores[T.TELEPORT].decoys == 5
    assert scores[T.RENDEZVOUS].decoys == 4
    assert result.glitches == 5  # the confirmation logic swallowed every decoy


def test_ablating_confirmation_turns_glitches_into_false_teleports(
    world: Path, tmp_path: Path
) -> None:
    settings = eval_settings(SETTINGS)
    plan, meta = make_plan(world, CFG, seed=42)
    truth = plan.truth(meta)
    injected = tmp_path / "injected.csv"
    write_injected(world, plan, injected)
    result = run_file(injected, settings.model_copy(update={"spoof_confirmation": False}))
    s = score_all(truth, result.events, result.emitted_at_ms)[T.TELEPORT]
    assert s.recall == 1.0
    assert s.decoy_fpr == 1.0
    assert s.precision is not None
    assert s.precision < 1.0


def test_disorder_does_not_change_the_event_set(world: Path, tmp_path: Path) -> None:
    settings = eval_settings(SETTINGS)
    plan, _ = make_plan(world, CFG, seed=42)
    ordered, shuffled = tmp_path / "o.csv", tmp_path / "s.csv"
    write_injected(world, plan, ordered)
    write_injected(world, plan, shuffled, Disorder(seed=7))
    a, b = run_file(ordered, settings), run_file(shuffled, settings)
    assert a.events  # something to compare
    assert event_set_diff(a.events, b.events) == ([], [], [])
    assert b.positions > a.positions  # the duplicates did arrive


def test_messages_carry_heartbeats_between_positions(world: Path) -> None:
    with world.open(encoding="utf-8", newline="") as fh:
        first = [m for _, m in zip(range(40), messages_from_csv(fh, 5000), strict=False)]
    assert isinstance(first[0], int)  # the first heartbeat precedes the first fix


def test_b5_writes_a_document_the_table_is_rendered_from(world: Path, tmp_path: Path) -> None:
    doc = run_b5(world, tmp_path / "work", 42, SETTINGS, CFG, review_n=3)
    doc = json.loads(json.dumps(doc))  # what a reader of bench/results/b5.json sees
    assert doc["disorder"]["identical"] is True
    assert doc["injected"]["scores"]["TELEPORT"]["recall"] == 1.0
    names = [a["name"] for a in doc["ablations"]]
    assert names == [
        "spoof confirmation off",
        "rendezvous hysteresis off",
        "coverage mask off",
    ]
    assert "skipped" in doc["ablations"][-1]  # honest: no mask exists to switch off
    assert (tmp_path / "work" / "ground_truth.json").exists()
    assert len(json.loads((tmp_path / "work" / "review_baseline.json").read_text("utf-8"))) == 0
    table = render_table(doc)
    assert "| DARK_GAP |" in table
    assert "spoof confirmation off" in table
    assert "identical" in table
