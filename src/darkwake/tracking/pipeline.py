"""Per-shard event-time pipeline: dedupe -> reorder -> watermark (DESIGN §4).

A pure state machine, ``(state, message) -> (state', outputs)`` (P2). The shell feeds it
one message at a time and does the I/O with whatever comes out. It is one instance per
shard, so each vessel's state has a single writer.

    pos ──► dedupe ──► late? ──► reorder buffer ──► watermark moves ──► Released fixes
                          └──────────────────────────────────────────► Late
    wm  ───────────────────────────────────────────► watermark moves ──► Released fixes

**Per message, never per batch.** The watermark moves and the buffer releases inside each
call, so what is released, what is late, and in which order depend only on the sequence of
messages, not on how the shell happened to chunk reads. That is what makes replays and
crash recovery reproducible (P3).

``drain()`` is for a finite input (replay, tests): it flushes what the watermark is still
holding back. A live system never ends and never calls it.
"""

from dataclasses import dataclass

from darkwake.domain.models import PositionReport
from darkwake.tracking.dedupe import Deduper, DedupeResult
from darkwake.tracking.reorder import ReorderBuffer
from darkwake.tracking.snapshot import Snapshot
from darkwake.tracking.watermark import Watermark


@dataclass(frozen=True, slots=True)
class Released:
    """A fix in event-time order (per vessel): safe to show to the detectors."""

    report: PositionReport


@dataclass(frozen=True, slots=True)
class Late:
    """A fix that arrived after a newer one of the same vessel was released.

    Counted and stored as evidence, never shown to a detector.
    """

    report: PositionReport


type Output = Released | Late


@dataclass
class PipelineStats:
    positions: int = 0
    watermarks: int = 0
    duplicates: int = 0
    variant_duplicates: int = 0  # same vessel, second and position; another field differs
    conflicting_duplicates: int = 0  # same vessel and second, other position: a spoof signal
    late: int = 0
    released: int = 0


class ShardPipeline:
    def __init__(self, allowed_lateness_ms: int, dedupe_window: int = 32) -> None:
        self._dedupe = Deduper(dedupe_window)
        self._reorder = ReorderBuffer()
        self._watermark = Watermark(allowed_lateness_ms)
        self.stats = PipelineStats()

    @property
    def watermark_ms(self) -> int | None:
        return self._watermark.value

    @property
    def buffered(self) -> int:
        return len(self._reorder)

    def on_position(self, report: PositionReport) -> list[Output]:
        self.stats.positions += 1
        match self._dedupe.check(report):
            case DedupeResult.DUPLICATE:
                self.stats.duplicates += 1
                return []
            case DedupeResult.VARIANT:
                self.stats.variant_duplicates += 1
                self._reorder.supersede(report)  # keeps the smaller copy, whichever came first
                return []
            case DedupeResult.CONFLICTING:
                self.stats.conflicting_duplicates += 1
                self._reorder.supersede(report)
                return []
            case DedupeResult.NEW:
                pass
        if self._reorder.holds(report):
            # Dedupe's bounded memory forgot this second, but the buffer still holds it.
            self.stats.duplicates += 1
            self._reorder.supersede(report)
            return []
        if self._reorder.is_late(report):
            self.stats.late += 1
            return [Late(report)]  # a late fix is older than the watermark: it moves nothing
        self._reorder.add(report)
        self._watermark.observe(report.ts_ms)
        return self._release()

    def on_watermark(self, ts_ms: int) -> list[Output]:
        """A ``wm`` heartbeat: the ingestor has reached event time ``ts_ms``."""
        self.stats.watermarks += 1
        self._watermark.observe(ts_ms)
        return self._release()

    def drain(self) -> list[Output]:
        released = self._reorder.drain()
        self.stats.released += len(released)
        return [Released(r) for r in released]

    # ------------------------------------------------------------------ checkpoint (§5.2)

    def snapshot(self) -> Snapshot:
        """Dedupe memory, held fixes and ``W``. Stats are metrics, not state: not saved."""
        return {
            "max_ts": self._watermark.snapshot(),
            "dedupe": self._dedupe.snapshot(),
            "reorder": self._reorder.snapshot(),
        }

    def restore(self, data: Snapshot) -> None:
        self._watermark.restore(data["max_ts"])
        self._dedupe.restore(data["dedupe"])
        self._reorder.restore(data["reorder"])

    def _release(self) -> list[Output]:
        # Even when W did not move: a fix that arrived behind W (but not late for its own
        # vessel) is already complete and must leave now, not wait for the next advance.
        w = self._watermark.value
        if w is None:
            return []
        released = self._reorder.release(w)
        self.stats.released += len(released)
        return [Released(r) for r in released]
