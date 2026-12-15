import pytest
from hypothesis import given
from hypothesis import strategies as st

from darkwake.ingest.watermarks import WatermarkEmitter


def test_first_event_emits_so_every_shard_has_a_watermark_from_the_start() -> None:
    assert WatermarkEmitter(1000).observe(5_300) == 5_300


def test_one_heartbeat_per_interval_of_event_time() -> None:
    emitter = WatermarkEmitter(1000)

    emitted = [emitter.observe(ts) for ts in (5_300, 5_900, 5_999, 6_000, 6_500, 7_001)]

    assert emitted == [5_300, None, None, 6_000, None, 7_001]


def test_a_hole_in_the_input_yields_one_heartbeat_not_one_per_missed_interval() -> None:
    emitter = WatermarkEmitter(1000)
    emitter.observe(1_000)

    assert emitter.observe(601_000) == 601_000
    assert emitter.observe(601_500) is None


def test_heartbeat_carries_the_newest_time_seen_even_if_input_steps_back() -> None:
    emitter = WatermarkEmitter(1000)
    emitter.observe(9_500)

    assert emitter.observe(9_100) is None  # older: no new bucket
    assert emitter.observe(10_200) == 10_200


def test_interval_must_be_positive() -> None:
    with pytest.raises(ValueError, match="interval_ms"):
        WatermarkEmitter(0)


@given(st.lists(st.integers(0, 10**12), max_size=300), st.integers(1, 5000))
def test_heartbeats_strictly_increase_and_never_exceed_the_input_so_far(
    times: list[int], interval: int
) -> None:
    emitter = WatermarkEmitter(interval)
    seen_max = 0
    last: int | None = None
    for ts in times:
        seen_max = max(seen_max, ts)
        beat = emitter.observe(ts)
        if beat is not None:
            assert beat == seen_max  # a promise about what has been sent, nothing more
            assert last is None or beat > last
            last = beat
