import pytest
from hypothesis import given
from hypothesis import strategies as st

from darkwake.tracking.watermark import Watermark


def test_undefined_until_the_first_observation() -> None:
    assert Watermark(60_000).value is None


def test_trails_the_newest_event_time_by_the_allowed_lateness() -> None:
    wm = Watermark(60_000)

    assert wm.observe(1_000_000) is True
    assert wm.value == 940_000


def test_an_older_event_time_does_not_move_it() -> None:
    wm = Watermark(1_000)
    wm.observe(10_000)

    assert wm.observe(9_500) is False
    assert wm.value == 9_000


def test_zero_lateness_means_the_watermark_is_the_newest_time() -> None:
    wm = Watermark(0)
    wm.observe(5_000)

    assert wm.value == 5_000


def test_negative_lateness_is_refused() -> None:
    with pytest.raises(ValueError, match="allowed_lateness_ms"):
        Watermark(-1)


@given(st.lists(st.integers(0, 10**13), min_size=1, max_size=100))
def test_never_moves_backwards_whatever_the_input_order(times: list[int]) -> None:
    wm = Watermark(60_000)
    previous: int | None = None
    for ts in times:
        moved = wm.observe(ts)
        assert wm.value is not None
        if previous is not None:
            assert wm.value >= previous
            assert moved == (wm.value > previous)
        previous = wm.value
    assert wm.value == max(times) - 60_000
