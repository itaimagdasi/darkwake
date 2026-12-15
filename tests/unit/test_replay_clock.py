import pytest

from darkwake.ingest.replay_clock import ReplayClock


class FakeTime:
    def __init__(self) -> None:
        self.t = 1000.0

    def __call__(self) -> float:
        return self.t


def test_first_event_is_due_immediately_and_anchors_the_replay() -> None:
    clock = ReplayClock(speed=100, now=FakeTime())

    assert clock.delay_for(1_000_000) == 0.0


def test_event_time_runs_speed_times_faster_than_wall_time() -> None:
    now = FakeTime()
    clock = ReplayClock(speed=100, now=now)
    clock.delay_for(0)

    # 60 s of event time at 100x = 0.6 s of wall time.
    assert clock.delay_for(60_000) == pytest.approx(0.6)
    now.t += 0.5
    assert clock.delay_for(60_000) == pytest.approx(0.1)


def test_schedule_is_absolute_so_skipped_short_waits_do_not_drift() -> None:
    now = FakeTime()
    clock = ReplayClock(speed=1, now=now)
    clock.delay_for(0)

    # Caller ignores tiny delays and never sleeps; the debt shows up in the next delay.
    for ts in range(1, 5):
        assert clock.delay_for(ts) == pytest.approx(ts / 1000)
    assert clock.delay_for(1000) == pytest.approx(1.0)


def test_running_behind_never_gives_a_negative_delay() -> None:
    now = FakeTime()
    clock = ReplayClock(speed=10, now=now)
    clock.delay_for(0)
    now.t += 50

    assert clock.delay_for(1000) == 0.0


def test_max_speed_never_waits() -> None:
    clock = ReplayClock(speed=None, now=FakeTime())

    assert [clock.delay_for(ts) for ts in (0, 10**9, 10**12)] == [0.0, 0.0, 0.0]


@pytest.mark.parametrize("speed", [0, -1.0])
def test_speed_must_be_positive(speed: float) -> None:
    with pytest.raises(ValueError, match="speed"):
        ReplayClock(speed=speed)
