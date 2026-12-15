from pathlib import Path

import pytest

from darkwake.domain.models import PositionReport
from darkwake.ingest.dma_csv import RejectReason
from darkwake.ingest.replay_clock import ReplayClock
from darkwake.ingest.runner import MIN_SLEEP_S, run_ingest

FIXTURE = Path(__file__).resolve().parents[1] / "fixtures" / "mini.csv"


class SimulatedTime:
    """One fake timeline shared by the clock, sleep() and the stopwatch."""

    def __init__(self) -> None:
        self.t = 0.0
        self.sleeps: list[float] = []

    def now(self) -> float:
        return self.t

    def sleep(self, seconds: float) -> None:
        self.sleeps.append(seconds)
        self.t += seconds


class RecordingProducer:
    def __init__(self, time: SimulatedTime) -> None:
        self.time = time
        self.buffer: list[PositionReport] = []
        self.sent: list[tuple[float, PositionReport]] = []  # (simulated send time, report)

    def add(self, report: PositionReport) -> None:
        self.buffer.append(report)

    def flush(self) -> int:
        count = len(self.buffer)
        self.sent += [(self.time.t, r) for r in self.buffer]
        self.buffer.clear()
        return count


def replay(speed: float | None) -> tuple[SimulatedTime, RecordingProducer, int, int]:
    time = SimulatedTime()
    producer = RecordingProducer(time)
    with FIXTURE.open(encoding="utf-8", newline="") as fh:
        stats = run_ingest(
            fh, producer, ReplayClock(speed, now=time.now), sleep=time.sleep, now=time.now
        )
    return time, producer, stats.accepted, sum(stats.rejected.values())


def test_counts_accepted_and_rejected_rows() -> None:
    _, producer, accepted, rejected = replay(speed=None)

    assert (accepted, rejected) == (3790, 1408)
    assert len(producer.sent) == 3790
    assert not producer.buffer  # final flush happened


def test_max_speed_never_sleeps() -> None:
    time, _, _, _ = replay(speed=None)

    assert time.sleeps == []


def test_replay_at_100x_takes_event_span_over_100() -> None:
    time, producer, _, _ = replay(speed=100)

    first, last = producer.sent[0][1].ts_ms, producer.sent[-1][1].ts_ms
    assert time.t == pytest.approx((last - first) / 1000 / 100, abs=MIN_SLEEP_S)
    assert all(s >= MIN_SLEEP_S for s in time.sleeps)


def test_no_message_is_sent_before_its_due_time() -> None:
    # The clock's guarantee is "never early" (within one skipped tick). "Never late" is
    # not guaranteed: a buffered message waits for the next flush (batch full or a sleep).
    time, producer, _, _ = replay(speed=100)
    ts0 = producer.sent[0][1].ts_ms

    early = [
        (sent_at, report.ts_ms)
        for sent_at, report in producer.sent
        if sent_at < (report.ts_ms - ts0) / 1000 / 100 - MIN_SLEEP_S
    ]
    assert early == []
    assert time.sleeps  # the replay really was paced


def test_rejects_are_counted_by_reason() -> None:
    time = SimulatedTime()
    producer = RecordingProducer(time)
    with FIXTURE.open(encoding="utf-8", newline="") as fh:
        stats = run_ingest(fh, producer, ReplayClock(None), now=time.now)

    assert stats.rejected == {
        RejectReason.NOT_A_VESSEL: 558,
        RejectReason.INVALID_MMSI: 653,
        RejectReason.POSITION_NOT_AVAILABLE: 197,
    }
