"""Slice 2.1 "done when": shuffled input -> sorted release; an idle shard still advances."""

from collections import defaultdict

from hypothesis import given, settings
from hypothesis import strategies as st

from darkwake.domain.models import PositionReport
from darkwake.tracking.pipeline import Late, Output, Released, ShardPipeline

LATENESS = 60_000
MMSIS = [219_000_001, 219_000_002, 219_000_003, 257_000_004]


def fix(
    mmsi: int, ts_ms: int, lat: float = 57.0, lon: float = 10.0, sog: float | None = None
) -> PositionReport:
    return PositionReport(mmsi=mmsi, ts_ms=ts_ms, lat=lat, lon=lon, sog_kn=sog, source="test")


def released(outputs: list[Output]) -> list[PositionReport]:
    return [o.report for o in outputs if isinstance(o, Released)]


def late(outputs: list[Output]) -> list[PositionReport]:
    return [o.report for o in outputs if isinstance(o, Late)]


# ----------------------------------------------------------------- properties


@st.composite
def disordered_fixes(draw: st.DrawFn) -> list[PositionReport]:
    """Fixes in an arrival order that is shuffled, but never by more than LATENESS.

    Each fix arrives at ``ts + jitter`` with ``0 <= jitter <= LATENESS``; sorting by that
    arrival time gives a random-looking order whose disorder is bounded exactly as the
    watermark assumes. (mmsi, ts) pairs are unique: no duplicates in this property.
    """
    pairs = draw(
        st.lists(
            st.tuples(st.sampled_from(MMSIS), st.integers(0, 600_000)),
            unique=True,
            max_size=150,
        )
    )
    jitters = draw(
        st.lists(st.integers(0, LATENESS), min_size=len(pairs), max_size=len(pairs)),
    )
    arrival = sorted(range(len(pairs)), key=lambda i: (pairs[i][1] + jitters[i], i))
    return [fix(*pairs[i]) for i in arrival]


@settings(max_examples=300, deadline=None)
@given(disordered_fixes())
def test_shuffled_input_is_released_sorted_and_nothing_is_late(
    arrivals: list[PositionReport],
) -> None:
    pipeline = ShardPipeline(LATENESS)
    outputs: list[Output] = []
    for report in arrivals:
        outputs += pipeline.on_position(report)
    # Before drain: the buffer holds only fixes the watermark has not passed yet.
    w = pipeline.watermark_ms
    held = pipeline.buffered
    outputs += pipeline.drain()

    out = released(outputs)
    assert late(outputs) == []
    assert sorted(out, key=lambda r: (r.mmsi, r.ts_ms)) == sorted(
        arrivals, key=lambda r: (r.mmsi, r.ts_ms)
    )  # nothing lost, nothing invented
    assert [r.ts_ms for r in out] == sorted(r.ts_ms for r in out)  # globally in time order
    by_vessel: dict[int, list[int]] = defaultdict(list)
    for r in out:
        by_vessel[r.mmsi].append(r.ts_ms)
    assert all(ts == sorted(ts) for ts in by_vessel.values())  # the guarantee detectors need
    if w is not None:  # the watermark held back exactly the fixes newer than it, no more
        assert held == sum(1 for r in arrivals if r.ts_ms > w)


@settings(max_examples=200, deadline=None)
@given(disordered_fixes())
def test_every_message_delivered_twice_gives_the_same_release(
    arrivals: list[PositionReport],
) -> None:
    once = ShardPipeline(LATENESS, dedupe_window=1000)
    twice = ShardPipeline(LATENESS, dedupe_window=1000)
    out_once: list[Output] = []
    out_twice: list[Output] = []
    for report in arrivals:
        out_once += once.on_position(report)
        out_twice += twice.on_position(report)
        out_twice += twice.on_position(report)  # at-least-once delivery (P4)
    out_once += once.drain()
    out_twice += twice.drain()

    assert out_twice == out_once
    assert twice.stats.duplicates == len(arrivals)


@settings(max_examples=200, deadline=None)
@given(
    disordered_fixes(),
    st.lists(st.integers(0, 700_000), max_size=20),
)
def test_heartbeats_never_release_early_or_reorder(
    arrivals: list[PositionReport], heartbeat_times: list[int]
) -> None:
    """Interleave heartbeats at arbitrary points: the release is the same sorted set.

    A heartbeat only says "event time has reached T". The ingestor sends them in
    non-decreasing order, so sort them and sprinkle them between the fixes.
    """
    pipeline = ShardPipeline(LATENESS)
    heartbeats = sorted(heartbeat_times)
    outputs: list[Output] = []
    for report in arrivals:
        # A heartbeat is only sent once the ingestor has reached its time, so it never
        # runs ahead of the fix that follows it.
        while heartbeats and heartbeats[0] <= report.ts_ms:
            outputs += pipeline.on_watermark(heartbeats.pop(0))
        outputs += pipeline.on_position(report)
    outputs += pipeline.drain()

    out = released(outputs)
    assert late(outputs) == []
    assert [r.ts_ms for r in out] == sorted(r.ts_ms for r in out)
    assert len(out) == len(arrivals)


# ----------------------------------------------------------------- the idle shard


def test_an_idle_shard_advances_on_heartbeats_alone() -> None:
    pipeline = ShardPipeline(LATENESS)
    assert pipeline.on_position(fix(MMSIS[0], 1_000_000)) == []  # held: W = 940_000 < ts
    assert pipeline.buffered == 1

    # No more traffic on this shard, ever. Only the ingestor's heartbeats arrive.
    assert pipeline.on_watermark(1_059_999) == []  # W = 999_999: one ms short
    out = pipeline.on_watermark(1_060_000)  # W = 1_000_000: the fix is now complete

    assert released(out) == [fix(MMSIS[0], 1_000_000)]
    assert pipeline.buffered == 0
    assert pipeline.watermark_ms == 1_000_000


def test_without_heartbeats_an_idle_shard_holds_its_last_fixes_forever() -> None:
    pipeline = ShardPipeline(LATENESS)
    pipeline.on_position(fix(MMSIS[0], 1_000_000))

    # This is the problem the heartbeat solves: silence moves nothing.
    assert pipeline.watermark_ms == 940_000
    assert pipeline.buffered == 1


def test_a_heartbeat_releases_exactly_the_fixes_it_has_passed() -> None:
    pipeline = ShardPipeline(10_000)
    for ts in (5_000, 15_000, 25_000):
        pipeline.on_position(fix(MMSIS[0], ts))  # W ends at 15_000: 5_000 and 15_000 released

    assert pipeline.buffered == 1
    out = pipeline.on_watermark(30_000)  # W = 20_000: still short of 25_000
    assert released(out) == []
    assert released(pipeline.on_watermark(35_000)) == [fix(MMSIS[0], 25_000)]


# ----------------------------------------------------------------- late data


def test_a_fix_older_than_one_already_released_for_its_vessel_is_late() -> None:
    pipeline = ShardPipeline(10_000)
    pipeline.on_position(fix(MMSIS[0], 100_000))
    pipeline.on_position(fix(MMSIS[1], 200_000))  # W = 190_000: releases MMSIS[0] @ 100_000

    out = pipeline.on_position(fix(MMSIS[0], 99_000))

    assert out == [Late(fix(MMSIS[0], 99_000))]
    assert pipeline.stats.late == 1
    assert pipeline.buffered == 1  # only the 200_000 fix; the late one was not buffered


def test_lateness_is_per_vessel_not_per_watermark() -> None:
    pipeline = ShardPipeline(10_000)
    pipeline.on_position(fix(MMSIS[0], 100_000))
    pipeline.on_position(fix(MMSIS[1], 200_000))  # W = 190_000

    # Behind W, but vessel 2 has nothing released yet: ordering for it is not at risk.
    out = pipeline.on_position(fix(MMSIS[2], 150_000))

    assert released(out) == [fix(MMSIS[2], 150_000)]
    assert late(out) == []


def test_a_fix_within_the_allowed_lateness_is_put_back_in_order() -> None:
    pipeline = ShardPipeline(10_000)
    pipeline.on_position(fix(MMSIS[0], 100_000))  # held
    pipeline.on_position(fix(MMSIS[1], 110_000))  # W = 100_000 -> releases MMSIS[0] @ 100_000

    # 9.999 s behind the newest event time: inside the allowed 10 s, so it is on time.
    out = pipeline.on_position(fix(MMSIS[0], 100_001))

    assert out == []  # on time, and held: W (100_000) has not reached it yet
    assert released(pipeline.drain()) == [fix(MMSIS[0], 100_001), fix(MMSIS[1], 110_000)]


def test_a_late_fix_never_moves_the_watermark() -> None:
    pipeline = ShardPipeline(10_000)
    pipeline.on_position(fix(MMSIS[0], 100_000))
    pipeline.on_position(fix(MMSIS[1], 200_000))
    before = pipeline.watermark_ms

    pipeline.on_position(fix(MMSIS[0], 50_000))

    assert pipeline.watermark_ms == before == 190_000


def test_equal_timestamp_after_release_is_late_not_a_zero_time_step() -> None:
    # A duplicate that slipped past a tiny dedupe window must not reach the detectors.
    pipeline = ShardPipeline(5_000, dedupe_window=1)
    pipeline.on_position(fix(MMSIS[0], 2_000))
    pipeline.on_position(fix(MMSIS[0], 1_000))  # window of 1: 2_000 is forgotten
    pipeline.on_position(fix(MMSIS[1], 10_000))  # W = 5_000: both released, newest = 2_000

    out = pipeline.on_position(fix(MMSIS[0], 2_000))  # looks new to dedupe, but not to reorder

    assert out == [Late(fix(MMSIS[0], 2_000))]


# ----------------------------------------------------------------- dedupe in the pipeline


def test_duplicates_are_dropped_and_each_kind_is_counted_separately() -> None:
    pipeline = ShardPipeline(LATENESS)
    pipeline.on_position(fix(MMSIS[0], 1_000, lat=57.0))

    assert pipeline.on_position(fix(MMSIS[0], 1_000, lat=57.0)) == []  # exact repeat
    assert pipeline.on_position(fix(MMSIS[0], 1_000, lat=57.0, sog=5.0)) == []  # same place
    assert pipeline.on_position(fix(MMSIS[0], 1_000, lat=58.0)) == []  # other place

    assert pipeline.stats.duplicates == 1
    assert pipeline.stats.variant_duplicates == 1
    assert pipeline.stats.conflicting_duplicates == 1
    assert pipeline.buffered == 1


def test_the_smaller_copy_survives_even_when_it_arrives_second() -> None:
    pipeline = ShardPipeline(LATENESS)
    pipeline.on_position(fix(MMSIS[0], 1_000, lat=58.0))
    pipeline.on_position(fix(MMSIS[0], 1_000, lat=57.0))

    assert released(pipeline.drain()) == [fix(MMSIS[0], 1_000, lat=57.0)]


def test_a_copy_that_arrives_after_release_changes_nothing() -> None:
    pipeline = ShardPipeline(0)
    pipeline.on_position(fix(MMSIS[0], 1_000, lat=58.0))  # released at once (lateness 0)

    assert pipeline.on_position(fix(MMSIS[0], 1_000, lat=57.0)) == []  # smaller, but too late
    assert pipeline.stats.conflicting_duplicates == 1
    assert pipeline.stats.late == 0  # a repeat, not an out-of-order fix


def test_a_repeat_dedupe_forgot_is_still_caught_while_the_original_is_buffered() -> None:
    pipeline = ShardPipeline(LATENESS, dedupe_window=1)
    pipeline.on_position(fix(MMSIS[0], 1_000))
    pipeline.on_position(fix(MMSIS[0], 2_000))  # window of 1: 1_000 is forgotten

    assert pipeline.on_position(fix(MMSIS[0], 1_000)) == []

    assert [r.ts_ms for r in released(pipeline.drain())] == [1_000, 2_000]  # one 1_000, not two


@st.composite
def disordered_fixes_with_copies(draw: st.DrawFn) -> list[PositionReport]:
    """Like ``disordered_fixes``, but a fix may arrive several times in different versions.

    Disorder is kept strictly under LATENESS: a copy exactly LATENESS behind arrives just as
    its sibling is released, the one case no buffer can reconcile.
    """
    pairs = draw(
        st.lists(
            st.tuples(st.sampled_from(MMSIS), st.integers(0, 600_000)),
            unique=True,
            max_size=60,
        )
    )
    copies: list[tuple[PositionReport, int]] = []
    for mmsi, ts in pairs:
        for _ in range(draw(st.integers(1, 3))):
            lat = draw(st.sampled_from([56.5, 57.0, 57.0, 57.000001, 57.000002, 57.5]))
            sog = draw(st.sampled_from([None, 0.0, 5.0]))
            copies.append((fix(mmsi, ts, lat=lat, sog=sog), draw(st.integers(0, LATENESS - 1))))
    order = sorted(range(len(copies)), key=lambda i: (copies[i][0].ts_ms + copies[i][1], i))
    return [copies[i][0] for i in order]


@settings(max_examples=300, deadline=None)
@given(disordered_fixes_with_copies())
def test_which_copy_survives_does_not_depend_on_arrival_order(
    arrivals: list[PositionReport],
) -> None:
    """The bug this guards: "first copy wins" made a shuffled replay differ from a clean one.

    Measured on 600 k real rows: 5% shuffle changed the surviving fix for 26 of 1,073 vessels.
    """
    pipeline = ShardPipeline(LATENESS, dedupe_window=1000)
    outputs: list[Output] = []
    for report in arrivals:
        outputs += pipeline.on_position(report)
    outputs += pipeline.drain()

    def content(r: PositionReport) -> tuple[float, float]:
        # Independent of the code under test: only lat and sog vary in this strategy.
        return (r.lat, -1.0 if r.sog_kn is None else r.sog_kn)

    best: dict[tuple[int, int], PositionReport] = {}
    for r in arrivals:
        key = (r.mmsi, r.ts_ms)
        if key not in best or content(r) < content(best[key]):
            best[key] = r
    assert late(outputs) == []
    assert sorted(released(outputs), key=lambda r: (r.mmsi, r.ts_ms)) == sorted(
        best.values(), key=lambda r: (r.mmsi, r.ts_ms)
    )
    # one fix per vessel-second reaches the detectors, in time order
    assert [r.ts_ms for r in released(outputs)] == sorted(r.ts_ms for r in released(outputs))


def test_equal_times_across_vessels_leave_in_vessel_order_whatever_the_arrival() -> None:
    a, b = fix(MMSIS[0], 5_000), fix(MMSIS[1], 5_000)
    forward, backward = ShardPipeline(1_000), ShardPipeline(1_000)
    for r in (a, b):
        forward.on_position(r)
    for r in (b, a):
        backward.on_position(r)

    assert released(forward.drain()) == released(backward.drain()) == [a, b]
