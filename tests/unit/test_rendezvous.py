"""Slice 3.3, pure half: the rendezvous pair state machine (DESIGN §6.3).

Two vessels per scenario, A on shard 0 and B on shard 1, one sample a minute, watermarks
that follow the samples. ``at(m)`` helpers give each vessel's position at minute ``m``;
``None`` means silent. Every claim here is one line of the §6.3 state machine.
"""

import random
from collections.abc import Callable, Sequence
from itertools import zip_longest

import orjson
import pytest
from hypothesis import given, settings
from hypothesis import strategies as st

from darkwake.detectors.rendezvous import (
    CloseReason,
    PairClosed,
    PairOpened,
    RendezvousConfig,
    RendezvousDetector,
    RendezvousOutput,
)
from darkwake.domain.geo import haversine_km
from darkwake.domain.models import NavStatus, PositionReport, ShipCategory

T0 = 1_796_882_400_000  # 2026-12-10 06:00 UTC, the fixture's day, on a tick boundary
MIN = 60_000
A, B = 219_000_001, 219_000_002
LAT, LON = 57.5, 10.5
KM_PER_DEG_LON = 59.8  # at 57.5 N
Pos = tuple[float, float] | None
Track = Callable[[int], Pos]


def east(metres: float) -> tuple[float, float]:
    return LAT, LON + metres / 1000 / KM_PER_DEG_LON


def fix(mmsi: int, minute: int, pos: tuple[float, float]) -> PositionReport:
    return PositionReport(
        mmsi=mmsi,
        ts_ms=T0 + minute * MIN,
        lat=pos[0],
        lon=pos[1],
        sog_kn=0.5,
        nav_status=NavStatus.UNDER_WAY_USING_ENGINE,
        ship_category=ShipCategory.CARGO,
        source="test",
    )


type Item = tuple[str, PositionReport] | tuple[str, int, int]


def feed(minutes: range, a: Track, b: Track) -> tuple[list[Item], list[Item]]:
    """Each shard's entries, in the order its tracker would send them."""
    shard0: list[Item] = []
    shard1: list[Item] = []
    for m in minutes:
        for mmsi, track, out, shard in ((A, a, shard0, 0), (B, b, shard1, 1)):
            pos = track(m)
            if pos is not None:
                out.append(("s", fix(mmsi, m, pos)))
            out.append(("w", shard, T0 + m * MIN))  # after the samples it covers
    return shard0, shard1


def lockstep(s0: Sequence[Item], s1: Sequence[Item]) -> list[Item]:
    """Alternate the two shards entry by entry (one a minute each, so minute by minute)."""
    return [x for pair in zip_longest(s0, s1) for x in pair if x is not None]


def apply(det: RendezvousDetector, items: Sequence[Item]) -> list[RendezvousOutput]:
    out: list[RendezvousOutput] = []
    for item in items:
        if item[0] == "s":
            assert isinstance(item[1], PositionReport)
            det.on_sample(item[1])
        else:
            assert isinstance(item[1], int)
            assert isinstance(item[2], int)
            out += det.on_watermark(item[1], item[2])
    return out


def run(
    minutes: range, a: Track, b: Track, cfg: RendezvousConfig | None = None
) -> tuple[RendezvousDetector, list[RendezvousOutput]]:
    det = RendezvousDetector(cfg or RendezvousConfig(), shard_count=2)
    s0, s1 = feed(minutes, a, b)
    merged = lockstep(s0, s1)
    return det, apply(det, merged)


def together(_: int) -> Pos:
    return east(0)


def always(metres: float) -> Track:
    return lambda _m: east(metres)


def opened(out: Sequence[RendezvousOutput]) -> list[PairOpened]:
    return [o for o in out if isinstance(o, PairOpened)]


def closed(out: Sequence[RendezvousOutput]) -> list[PairClosed]:
    return [o for o in out if isinstance(o, PairClosed)]


# ---------------------------------------------------------------------- open


def test_two_slow_vessels_300_m_apart_for_a_hour_open_exactly_once() -> None:
    det, out = run(range(0, 91), together, always(300))

    (o,) = opened(out)
    assert closed(out) == []
    assert (o.a.mmsi, o.b.mmsi) == (A, B)
    assert o.start_ts_ms == T0  # first tick of the unbroken run
    assert o.tick_ms == T0 + 60 * MIN  # emitted at start + T_MIN, not before
    assert o.duration_ms == 60 * MIN
    assert o.km == pytest.approx(0.3, abs=0.01)
    assert det.open_pairs == 1


def test_one_minute_short_of_the_hour_is_not_a_rendezvous() -> None:
    det, out = run(range(0, 60), together, always(300))  # ticks 0..59: 59 minutes together
    assert out == []
    assert det.candidates == 1


def test_a_pair_that_parts_before_the_hour_is_forgotten() -> None:
    def b(m: int) -> Pos:
        return east(300) if m < 40 else east(2000)

    det, out = run(range(0, 120), together, b)
    assert out == []
    assert (det.open_pairs, det.candidates) == (0, 0)
    assert det.stats.candidates_dropped == 1


def test_one_tick_apart_is_forgiven_two_start_the_clock_again() -> None:
    def blip(gap: range) -> Track:
        return lambda m: east(2000) if m in gap else east(300)

    # One missed tick inside the hour: still one unbroken run from minute 0.
    _, out = run(range(0, 80), together, blip(range(30, 31)))
    (o,) = opened(out)
    assert (o.start_ts_ms, o.tick_ms) == (T0, T0 + 60 * MIN)

    # Two in a row: the candidate is dropped and the hour starts over at minute 32.
    _, out = run(range(0, 120), together, blip(range(30, 32)))
    (o,) = opened(out)
    assert o.start_ts_ms == T0 + 32 * MIN
    assert o.tick_ms == T0 + 92 * MIN


def test_a_pair_just_outside_500_m_never_becomes_a_candidate() -> None:
    det, out = run(range(0, 200), together, always(700))
    assert out == []
    assert det.stats.candidates_started == 0


# ---------------------------------------------------------------------- hysteresis


def parted(from_min: int, until_min: int, metres: float) -> Track:
    """B sits 300 m away except between the two minutes, when it is ``metres`` away."""
    return lambda m: east(metres) if from_min <= m < until_min else east(300)


def test_drifting_to_700_m_does_not_close_a_pair_that_is_open() -> None:
    # 700 m: outside D (500 m) but inside the leave distance (750 m): hysteresis.
    det, out = run(range(0, 200), together, parted(70, 200, 700))
    assert len(opened(out)) == 1
    assert closed(out) == []
    assert det.open_pairs == 1


def test_without_hysteresis_the_same_drift_closes_it() -> None:
    cfg = RendezvousConfig(use_hysteresis=False)
    _, out = run(range(0, 200), together, parted(70, 200, 700), cfg)
    assert len(opened(out)) == 1
    (c,) = closed(out)
    assert c.reason is CloseReason.DISTANCE
    assert c.tick_ms == T0 + 70 * MIN  # one tick beyond D is enough


def test_two_ships_oscillating_around_500_m_never_flap() -> None:
    def wobble(m: int) -> Pos:
        return east(450) if m % 2 else east(550)

    det, out = run(range(0, 240), together, wobble)
    assert len(opened(out)) == 1
    assert closed(out) == []
    assert det.open_pairs == 1


def test_beyond_the_leave_distance_for_two_ticks_closes_and_end_is_the_last_sighting() -> None:
    _, out = run(range(0, 200), together, parted(80, 200, 900))
    (c,) = closed(out)
    assert c.reason is CloseReason.DISTANCE
    assert c.start_ts_ms == T0
    assert c.end_ts_ms == T0 + 79 * MIN  # the last tick they were together
    assert c.tick_ms == T0 + 81 * MIN  # decided at the second tick apart
    assert c.km == pytest.approx(0.3, abs=0.01)  # the distance at the last sighting
    assert haversine_km(c.a.lat, c.a.lon, c.b.lat, c.b.lon) == pytest.approx(0.3, abs=0.01)


def test_a_single_tick_beyond_the_leave_distance_is_forgiven() -> None:
    det, out = run(range(0, 200), together, parted(80, 81, 900))
    assert closed(out) == []
    assert det.open_pairs == 1


def test_a_pair_that_comes_back_after_closing_is_a_new_event() -> None:
    def b(m: int) -> Pos:
        return east(2000) if 80 <= m < 100 else east(300)

    _, out = run(range(0, 200), together, b)
    first, second = opened(out)
    assert len(closed(out)) == 1
    assert first.start_ts_ms == T0
    assert second.start_ts_ms == T0 + 100 * MIN  # a new run, a new event key


# ---------------------------------------------------------------------- staleness


def test_a_vessel_that_sails_on_closes_the_pair_after_ten_silent_minutes() -> None:
    # B stops reporting slow samples at minute 80 (it sped up): its last sample is minute 79.
    def b(m: int) -> Pos:
        return east(300) if m < 80 else None

    _, out = run(range(0, 200), together, b)
    (c,) = closed(out)
    assert c.reason is CloseReason.STALE
    assert c.tick_ms == T0 + 90 * MIN  # first tick more than 10 min after minute 79: 79+10 < 90
    # end_ts is the last tick with both samples fresh (<= 5 min): minute 84.
    assert c.end_ts_ms == T0 + 84 * MIN


def test_a_sample_five_to_ten_minutes_old_keeps_the_pair_open_without_extending_it() -> None:
    def b(m: int) -> Pos:
        return east(300) if (m < 80 or m >= 88) else None  # silent for 8 min, then back

    det, out = run(range(0, 200), together, b)
    assert closed(out) == []
    assert det.open_pairs == 1


def test_a_vessel_missing_at_the_join_but_known_is_not_a_stranger() -> None:
    # Samples older than 5 min do not join (a candidate is dropped), see the previous tests;
    # here the *fresh* edge: exactly 5 minutes old still joins.
    def b(m: int) -> Pos:
        return east(300) if m % 5 == 0 else None  # one sample every 5 minutes

    det, out = run(range(0, 90), together, b)
    assert len(opened(out)) == 1
    assert det.open_pairs == 1


# ---------------------------------------------------------------------- ports


class Quay:
    def is_port(self, lat: float, lon: float) -> bool:
        return abs(lat - LAT) < 0.01 and abs(lon - LON) < 0.05


def test_a_port_mask_keeps_ships_moored_at_the_same_quay_from_being_a_rendezvous() -> None:
    det = RendezvousDetector(RendezvousConfig(), shard_count=2, ports=Quay())
    s0, s1 = feed(range(0, 120), together, always(100))
    assert apply(det, lockstep(s0, s1)) == []
    assert det.stats.port_excluded > 0
    assert det.stats.candidates_started == 0


# ---------------------------------------------------------------------- the clock


def test_nothing_happens_until_every_shard_has_reported() -> None:
    det = RendezvousDetector(RendezvousConfig(), shard_count=3)
    s0, s1 = feed(range(0, 120), together, always(300))
    assert apply(det, s0 + s1) == []  # shard 2 never spoke: the clock cannot start
    assert det.watermark_ms is None
    assert det.last_tick_ms is None
    assert det.stats.ticks == 0


def test_a_shard_that_lags_holds_the_whole_stage_back() -> None:
    det = RendezvousDetector(RendezvousConfig(), shard_count=2)
    s0, s1 = feed(range(0, 120), together, always(300))
    assert apply(det, s0) == []  # shard 1 has said nothing yet
    out = apply(det, s1[:20])  # ... and now only up to minute ~10
    assert out == []
    assert det.watermark_ms == T0 + 9 * MIN
    assert det.last_tick_ms == T0 + 9 * MIN
    out = apply(det, s1[20:])
    assert len(opened(out)) == 1


def test_ticks_run_in_order_and_never_ahead_of_the_global_watermark() -> None:
    det = RendezvousDetector(RendezvousConfig(), shard_count=2)
    s0, s1 = feed(range(0, 30), together, always(300))
    apply(det, s0)
    apply(det, s1)
    assert det.last_tick_ms == T0 + 29 * MIN
    assert det.stats.ticks == 30


def test_the_first_tick_is_the_first_one_with_data_not_the_first_watermark() -> None:
    # Samples only from minute 10 on: the run starts at tick 10, whatever the shards said first.
    _, out = run(range(0, 100), lambda m: east(0) if m >= 10 else None, always(300))
    (o,) = opened(out)
    assert o.start_ts_ms == T0 + 10 * MIN


# ---------------------------------------------------------------------- determinism (P3)


def departing(m: int) -> Pos:
    return east(300) if m < 95 else east(300 + 150 * (m - 94))  # drifts away at 9 km/h


def reference() -> list[RendezvousOutput]:
    return run(range(0, 140), together, departing)[1]


def test_the_reference_scenario_opens_then_closes() -> None:
    out = reference()
    assert [type(o).__name__ for o in out] == ["PairOpened", "PairClosed"]
    assert closed(out)[0].reason is CloseReason.DISTANCE


@settings(max_examples=60, deadline=None)
@given(st.randoms(use_true_random=False))
def test_the_interleaving_of_the_shards_never_changes_the_result(rng: random.Random) -> None:
    s0, s1 = feed(range(0, 140), together, departing)
    queues = [list(s0), list(s1)]
    merged: list[Item] = []
    while queues[0] or queues[1]:
        # Random merge: each shard's own order is kept, the interleaving is arbitrary.
        pick = rng.choice([q for q in queues if q])
        merged.append(pick.pop(0))
    det = RendezvousDetector(RendezvousConfig(), shard_count=2)
    assert apply(det, merged) == reference()


def test_redelivered_entries_change_nothing() -> None:
    s0, s1 = feed(range(0, 140), together, departing)
    merged = lockstep(s0, s1)
    doubled = [y for x in merged for y in (x, x)]  # every entry delivered twice
    det = RendezvousDetector(RendezvousConfig(), shard_count=2)
    assert apply(det, doubled) == reference()
    assert det.stats.duplicate_samples > 0


def test_a_replayed_prefix_after_a_crash_changes_nothing() -> None:
    s0, s1 = feed(range(0, 140), together, departing)
    merged = lockstep(s0, s1)
    det = RendezvousDetector(RendezvousConfig(), shard_count=2)
    # The batch up to item 150 is re-delivered once the process is back.
    assert apply(det, merged[:150] + merged[100:]) == reference()


@pytest.mark.parametrize("split", range(0, 280, 7))
def test_restart_from_a_json_checkpoint_at_any_point_gives_the_same_events(split: int) -> None:
    s0, s1 = feed(range(0, 140), together, departing)
    merged = lockstep(s0, s1)
    first = RendezvousDetector(RendezvousConfig(), shard_count=2)
    out = apply(first, merged[:split])
    second = RendezvousDetector(RendezvousConfig(), shard_count=2)
    second.restore(orjson.loads(orjson.dumps(first.snapshot())))
    assert out + apply(second, merged[split:]) == reference()


def test_the_checkpoint_is_stable_bytes() -> None:
    s0, s1 = feed(range(0, 100), together, always(300))
    merged = lockstep(s0, s1)
    a = RendezvousDetector(RendezvousConfig(), shard_count=2)
    b = RendezvousDetector(RendezvousConfig(), shard_count=2)
    apply(a, merged)
    apply(b, merged)
    assert orjson.dumps(a.snapshot()) == orjson.dumps(b.snapshot())


def test_a_checkpoint_of_another_version_is_refused() -> None:
    det = RendezvousDetector(RendezvousConfig(), shard_count=2)
    snap = det.snapshot()
    snap["v"] = 99
    with pytest.raises(ValueError, match="need 1"):
        det.restore(snap)


# ---------------------------------------------------------------------- memory


def test_state_stays_bounded_over_a_long_run() -> None:
    det, _ = run(range(0, 600), together, always(300))
    assert det.samples_buffered <= 4  # the latest sample of each vessel, nothing older
    assert det.vessels == 2


def test_a_vessel_that_left_for_good_is_forgotten() -> None:
    def b(m: int) -> Pos:
        return east(300) if m < 20 else None

    det, _ = run(range(0, 120), together, b)
    assert det.vessels == 1


def test_a_late_sample_is_counted_and_kept_for_later_ticks() -> None:
    det = RendezvousDetector(RendezvousConfig(), shard_count=1)
    det.on_sample(fix(A, 10, east(0)))
    det.on_watermark(0, T0 + 10 * MIN)
    det.on_sample(fix(B, 5, east(100)))  # held back by the spoof detector, say
    assert det.stats.late_samples == 1
    assert det.samples_buffered == 2


# ---------------------------------------------------------------------- config


@pytest.mark.parametrize(
    "kwargs",
    [
        {"d_km": 0},
        {"tick_ms": 0},
        {"t_min_ms": 0},
        {"close_factor": 0.9},
        {"close_ticks": 0},
        {"candidate_miss_ticks": 0},
        {"stale_ms": 11 * MIN},
    ],
)
def test_nonsense_thresholds_are_refused(kwargs: dict[str, float]) -> None:
    with pytest.raises(ValueError, match=r"must|>="):
        RendezvousConfig(**kwargs)  # type: ignore[arg-type]
