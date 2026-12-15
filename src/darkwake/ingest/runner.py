"""The ingest loop: parse -> (reject | pace -> produce)."""

import time
from collections import Counter
from collections.abc import Callable, Iterable
from dataclasses import dataclass, field
from typing import Protocol

from darkwake.domain.models import PositionReport
from darkwake.ingest.dma_csv import Rejected, RejectReason, read_dma_csv
from darkwake.ingest.replay_clock import ReplayClock
from darkwake.ingest.watermarks import WatermarkEmitter


class Producer(Protocol):
    """What the loop needs from a producer (ShardedProducer in prod, a fake in tests)."""

    def add(self, report: PositionReport) -> None: ...

    def add_watermark(self, ts_ms: int) -> None: ...

    def flush(self) -> int: ...


# Sleeping for less than this costs more than it is worth (timer resolution, syscall).
# Skipped short waits don't accumulate drift: the clock computes an absolute due time
# from the anchor, so the next event's delay already includes them.
MIN_SLEEP_S = 0.005


@dataclass
class IngestStats:
    accepted: int = 0
    watermarks: int = 0  # heartbeats emitted (each goes to every shard)
    rejected: Counter[RejectReason] = field(default_factory=Counter)
    elapsed_s: float = 0.0

    @property
    def rows(self) -> int:
        return self.accepted + self.rejected.total()

    @property
    def rows_per_s(self) -> float:
        return self.rows / self.elapsed_s if self.elapsed_s else 0.0


def run_ingest(
    lines: Iterable[str],
    producer: Producer,
    clock: ReplayClock,
    sleep: Callable[[float], None] = time.sleep,
    now: Callable[[], float] = time.perf_counter,
    watermarks: WatermarkEmitter | None = None,
) -> IngestStats:
    stats = IngestStats()
    started = now()
    for result in read_dma_csv(lines):
        if isinstance(result, Rejected):
            stats.rejected[result.reason] += 1
            continue
        delay = clock.delay_for(result.ts_ms)
        if delay >= MIN_SLEEP_S:
            # Never hold buffered messages while idle: send them, then wait.
            producer.flush()
            sleep(delay)
        if watermarks is not None and (heartbeat := watermarks.observe(result.ts_ms)) is not None:
            producer.add_watermark(heartbeat)
            stats.watermarks += 1
        producer.add(result)
        stats.accepted += 1
    producer.flush()
    stats.elapsed_s = now() - started
    return stats
