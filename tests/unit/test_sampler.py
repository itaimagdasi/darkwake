"""Slice 2.6: the D5 sampler, alone. One stored fix per vessel per event-time bucket."""

import orjson
import pytest
from hypothesis import given
from hypothesis import strategies as st

from darkwake.domain.models import PositionReport
from darkwake.tracking.sampler import TrackSampler

A, B = 219_000_001, 219_000_002


def fix(mmsi: int, ts_ms: int) -> PositionReport:
    return PositionReport(mmsi=mmsi, ts_ms=ts_ms, lat=57.0, lon=10.0, source="test")


def test_first_fix_of_each_bucket_is_admitted_the_rest_are_not() -> None:
    s = TrackSampler(10_000)
    got = [s.admit(fix(A, t)) for t in (0, 3_000, 9_999, 10_000, 10_001, 25_000)]
    assert got == [True, False, False, True, False, True]


def test_buckets_are_event_time_floor_not_time_since_the_last_stored_fix() -> None:
    s = TrackSampler(10_000)
    assert s.admit(fix(A, 9_000))
    assert s.admit(fix(A, 10_000))  # only 1 s later, but a new bucket: stored


def test_vessels_are_independent() -> None:
    s = TrackSampler(10_000)
    assert s.admit(fix(A, 1_000))
    assert s.admit(fix(B, 1_000))
    assert not s.admit(fix(A, 2_000))


def test_a_stray_older_fix_cannot_reopen_a_bucket() -> None:
    s = TrackSampler(10_000)
    assert s.admit(fix(A, 25_000))
    assert not s.admit(fix(A, 5_000))


def test_a_bucket_of_one_ms_stores_every_distinct_fix() -> None:
    s = TrackSampler(1)
    assert [s.admit(fix(A, t)) for t in (1, 2, 3)] == [True, True, True]


def test_bucket_must_be_positive() -> None:
    with pytest.raises(ValueError, match="bucket_ms"):
        TrackSampler(0)


@given(
    split=st.integers(0, 40),
    steps=st.lists(st.integers(0, 4_000), min_size=1, max_size=40),
)
def test_restoring_from_a_snapshot_changes_nothing(split: int, steps: list[int]) -> None:
    times = [sum(steps[: i + 1]) for i in range(len(steps))]  # non-decreasing event time
    fixes = [fix(A if i % 3 else B, t) for i, t in enumerate(times)]
    whole = TrackSampler(10_000)
    expected = [whole.admit(f) for f in fixes]

    cut = min(split, len(fixes))
    first = TrackSampler(10_000)
    got = [first.admit(f) for f in fixes[:cut]]
    second = TrackSampler(10_000)
    second.restore(orjson.loads(orjson.dumps(first.snapshot())))
    got += [second.admit(f) for f in fixes[cut:]]
    assert got == expected
