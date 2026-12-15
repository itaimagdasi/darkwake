import pytest
from hypothesis import given
from hypothesis import strategies as st

from darkwake.domain.models import PositionReport
from darkwake.tracking.dedupe import Deduper, DedupeResult

MMSI = 219_000_123


def fix(
    ts_ms: int,
    lat: float = 57.0,
    lon: float = 10.0,
    mmsi: int = MMSI,
    sog_kn: float | None = None,
) -> PositionReport:
    return PositionReport(mmsi=mmsi, ts_ms=ts_ms, lat=lat, lon=lon, sog_kn=sog_kn, source="test")


def test_first_sight_is_new_and_exact_repeat_is_duplicate() -> None:
    dedupe = Deduper()

    assert dedupe.check(fix(1000)) is DedupeResult.NEW
    assert dedupe.check(fix(1000)) is DedupeResult.DUPLICATE


def test_same_second_different_position_is_conflicting() -> None:
    dedupe = Deduper()
    dedupe.check(fix(1000, lat=57.0))

    assert dedupe.check(fix(1000, lat=57.5)) is DedupeResult.CONFLICTING


def test_same_position_but_another_field_is_a_variant() -> None:
    dedupe = Deduper()
    dedupe.check(fix(1000, sog_kn=10.0))

    assert dedupe.check(fix(1000, sog_kn=10.2)) is DedupeResult.VARIANT
    assert dedupe.check(fix(1000, sog_kn=None)) is DedupeResult.VARIANT


def test_the_smallest_fingerprint_is_remembered_whatever_the_arrival_order() -> None:
    # Survivor = smallest copy, so a repeat of it is a plain duplicate and a repeat of a
    # loser is still a conflict, no matter which came first.
    dedupe = Deduper()
    dedupe.check(fix(1000, lat=57.5))  # first to arrive, but not the smallest
    assert dedupe.check(fix(1000, lat=57.0)) is DedupeResult.CONFLICTING  # the survivor

    assert dedupe.check(fix(1000, lat=57.0)) is DedupeResult.DUPLICATE
    assert dedupe.check(fix(1000, lat=57.5)) is DedupeResult.CONFLICTING


def test_copies_a_few_centimetres_apart_are_variants_of_the_same_place() -> None:
    dedupe = Deduper()
    dedupe.check(fix(1000, lat=57.000001))

    # Same ~1 m cell, so not a conflict, but not bit-identical either: which one survives
    # must be decided by content (see the module docstring), so it is a VARIANT.
    assert dedupe.check(fix(1000, lat=57.000002)) is DedupeResult.VARIANT
    assert dedupe.check(fix(1000, lat=57.000001)) is DedupeResult.DUPLICATE  # the smaller one


def test_positions_a_few_metres_apart_conflict() -> None:
    dedupe = Deduper()
    dedupe.check(fix(1000, lat=57.00000))

    assert dedupe.check(fix(1000, lat=57.00005)) is DedupeResult.CONFLICTING  # ~5.5 m


def test_vessels_are_independent() -> None:
    dedupe = Deduper()
    dedupe.check(fix(1000, mmsi=MMSI))

    assert dedupe.check(fix(1000, mmsi=MMSI + 1)) is DedupeResult.NEW
    assert dedupe.vessels == 2


def test_memory_is_bounded_oldest_arrival_is_forgotten_first() -> None:
    dedupe = Deduper(window=2)
    for ts in (1000, 2000, 3000):
        dedupe.check(fix(ts))

    assert dedupe.check(fix(3000)) is DedupeResult.DUPLICATE
    assert dedupe.check(fix(2000)) is DedupeResult.DUPLICATE
    assert dedupe.check(fix(1000)) is DedupeResult.NEW  # evicted: looks new again (documented)


def test_window_must_be_positive() -> None:
    with pytest.raises(ValueError, match="window"):
        Deduper(window=0)


@given(st.lists(st.integers(0, 10_000_000), max_size=200))
def test_an_immediate_repeat_is_always_a_duplicate(timestamps: list[int]) -> None:
    dedupe = Deduper(window=1)  # the smallest memory still catches back-to-back repeats

    for i, ts in enumerate(timestamps):
        repeats_previous = i > 0 and timestamps[i - 1] == ts
        first = dedupe.check(fix(ts))
        again = dedupe.check(fix(ts))
        assert first is (DedupeResult.DUPLICATE if repeats_previous else DedupeResult.NEW)
        assert again is DedupeResult.DUPLICATE
