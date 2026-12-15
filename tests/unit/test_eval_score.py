"""The scorer (DESIGN §8.3): matching, attribution, the four numbers."""

import pytest

from darkwake.domain.events import AnomalyEvent, AnomalyStatus, AnomalyType, point_wkt
from darkwake.eval.score import DetectorScore, event_set_diff, matches, score_type
from darkwake.eval.truth import DECOY_GLITCH, DECOY_SHORT_STAY, GroundTruth, TruthItem

MIN = 60_000
A, B, REAL = 219_000_001, 299_000_001, 219_000_777
T = AnomalyType


def event(
    type_: AnomalyType,
    mmsi: int,
    start: int,
    end: int | None = None,
    other: int | None = None,
) -> AnomalyEvent:
    return AnomalyEvent(
        type=type_,
        status=AnomalyStatus.OPEN if end is None else AnomalyStatus.CLOSED,
        mmsi=mmsi,
        other_mmsi=other,
        start_ts_ms=start,
        end_ts_ms=end,
        score=0.5,
        geom_wkt=point_wkt(10.0, 57.0),
        lat=57.0,
        lon=10.0,
        detector_version="test",
    )


def gap(start: int, end: int, mmsi: int = A) -> TruthItem:
    return TruthItem(T.DARK_GAP, mmsi, start, end, subject=mmsi)


@pytest.mark.parametrize(
    ("ev", "expected"),
    [
        (event(T.DARK_GAP, A, 1000 * MIN, 1100 * MIN), True),
        (event(T.DARK_GAP, A, 1005 * MIN, 1100 * MIN), True),  # +5 min: on the tolerance
        (event(T.DARK_GAP, A, 1006 * MIN, 1100 * MIN), False),  # start off by 6 min
        (event(T.DARK_GAP, A, 995 * MIN), True),  # still open: not over yet
        (event(T.DARK_GAP, REAL, 1000 * MIN, 1100 * MIN), False),  # another vessel
        (event(T.TELEPORT, A, 1000 * MIN, 1000 * MIN), False),  # another type
        (event(T.DARK_GAP, A, 900 * MIN, 940 * MIN), False),  # ends before the truth starts
    ],
)
def test_matching_rule(ev: AnomalyEvent, expected: bool) -> None:
    assert matches(ev, gap(1000 * MIN, 1100 * MIN)) is expected


def test_pair_must_be_the_same_pair() -> None:
    item = TruthItem(T.RENDEZVOUS, A, 0, 100 * MIN, subject=B, other_mmsi=B)
    assert matches(event(T.RENDEZVOUS, A, 0, 100 * MIN, other=B), item)
    assert not matches(event(T.RENDEZVOUS, A, 0, 100 * MIN, other=REAL), item)


def score_gaps(
    truth: list[TruthItem], events: list[AnomalyEvent], emitted: dict[str, int]
) -> DetectorScore:
    return score_type(T.DARK_GAP, GroundTruth(1, tuple(truth)), {e.key: e for e in events}, emitted)


def test_recall_precision_and_latency() -> None:
    truth = [gap(100 * MIN, 200 * MIN, A), gap(100 * MIN, 200 * MIN, A + 1)]
    hit = event(T.DARK_GAP, A, 100 * MIN, 200 * MIN)
    wrong_time = event(T.DARK_GAP, A + 1, 500 * MIN, 600 * MIN)  # injected vessel, wrong time
    s = score_gaps(truth, [hit, wrong_time], {hit.key: 131 * MIN, wrong_time.key: 531 * MIN})
    assert (s.matched_targets, s.targets, s.recall) == (1, 2, 0.5)
    assert (s.true_alerts, s.alerts_on_injected, s.precision) == (1, 2, 0.5)
    assert s.latency_ms == (31 * MIN,)


def test_alert_on_an_untouched_vessel_is_not_a_false_positive() -> None:
    hit = event(T.DARK_GAP, A, 100 * MIN, 200 * MIN)
    real = event(T.DARK_GAP, REAL, 50 * MIN, 90 * MIN)  # the engine found it by itself
    s = score_gaps([gap(100 * MIN, 200 * MIN)], [hit, real], {hit.key: 131 * MIN, real.key: 0})
    assert s.precision == 1.0
    assert s.unscored_alerts == 1


def test_decoys_are_counted_apart_from_targets() -> None:
    glitch = TruthItem(T.TELEPORT, A, 100 * MIN, 100 * MIN, subject=A, decoy=DECOY_GLITCH)
    truth = GroundTruth(1, (glitch,))
    quiet = score_type(T.TELEPORT, truth, {}, {})
    assert (quiet.decoys, quiet.decoys_flagged, quiet.decoy_fpr) == (1, 0, 0.0)
    assert quiet.recall is None  # no targets: undefined, not 100 %
    flagged = event(T.TELEPORT, A, 100 * MIN, 100 * MIN)
    loud = score_type(T.TELEPORT, truth, {flagged.key: flagged}, {flagged.key: 101 * MIN})
    assert loud.decoy_fpr == 1.0
    assert loud.precision == 0.0  # an alert on an injected vessel that matches no target


def test_rendezvous_is_attributed_through_the_synthetic_vessel() -> None:
    target = TruthItem(T.RENDEZVOUS, A, 0, 100 * MIN, subject=B, other_mmsi=B)
    short = TruthItem(
        T.RENDEZVOUS, A + 1, 0, 30 * MIN, subject=B + 1, other_mmsi=B + 1, decoy=DECOY_SHORT_STAY
    )
    truth = GroundTruth(1, (target, short))
    found = event(T.RENDEZVOUS, A, 0, 100 * MIN, other=B)
    real_pair = event(T.RENDEZVOUS, REAL, 0, 100 * MIN, other=REAL + 1)
    events = {found.key: found, real_pair.key: real_pair}
    s = score_type(T.RENDEZVOUS, truth, events, {found.key: 61 * MIN, real_pair.key: 61 * MIN})
    assert (s.recall, s.precision, s.decoy_fpr, s.unscored_alerts) == (1.0, 1.0, 0.0, 1)


def test_latency_percentiles() -> None:
    truth = [gap(i * 1000 * MIN, i * 1000 * MIN + 100 * MIN, A + i) for i in range(1, 11)]
    events = [
        event(T.DARK_GAP, A + i, i * 1000 * MIN, i * 1000 * MIN + 100 * MIN) for i in range(1, 11)
    ]
    emitted = {e.key: e.start_ts_ms + (i + 30) * MIN for i, e in enumerate(events, start=1)}
    j = score_gaps(truth, events, emitted).to_json(floor_ms=30 * MIN)
    assert (j["latency_p50_ms"], j["latency_p95_ms"], j["latency_max_ms"]) == (
        35 * MIN,
        40 * MIN,
        40 * MIN,
    )
    assert j["latency_floor_ms"] == 30 * MIN


def test_event_set_diff() -> None:
    a = event(T.DARK_GAP, A, 0, 10 * MIN)
    b = event(T.DARK_GAP, A + 1, 0)
    b_closed = event(T.DARK_GAP, A + 1, 0, 50 * MIN)
    c = event(T.TELEPORT, A + 2, 0, 0)
    assert event_set_diff({a.key: a, b.key: b}, {a.key: a, b.key: b}) == ([], [], [])
    assert event_set_diff({a.key: a, b.key: b}, {b.key: b_closed, c.key: c}) == (
        [a.key],
        [c.key],
        [b.key],
    )
