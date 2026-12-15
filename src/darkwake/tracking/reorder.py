"""Reorder buffer: turn bounded disorder back into event-time order (DESIGN §4).

Fixes are held in a min-heap keyed by event time and released once the watermark has passed
them. Detectors downstream can then assume each vessel's fixes arrive in time order.

One heap per shard, not one per vessel as §4 sketches: the watermark is per shard, so
"release everything <= W" is a pop-while-top <= W on a single heap, O(log n) per fix. Per-
vessel heaps would need a scan over all vessels at every watermark step. A shard-wide heap
releases in global time order, so each vessel's own order follows.

*Late* means: this vessel already had a fix released at the same or a later time. Releasing
this one would run that vessel's clock backwards, so it is refused (the caller stores it as
``LATE`` evidence but never shows it to a detector). Lateness is judged per vessel, not
against ``W``: a fix behind ``W`` that is still newer than everything released for *its*
vessel breaks no per-vessel ordering, so it is kept.

Heap order is ``(ts, mmsi, seq)``: ties on time break by vessel, then arrival. Equal-time
fixes of different vessels therefore leave in the same order however they arrived.

At most one fix per ``(mmsi, ts)`` is ever buffered, so a vessel's clock never stands still
between two released fixes. If a second copy turns up while the first is still held, the one
with the smaller fingerprint is kept (see ``dedupe``), whichever came first.

Pure: no I/O, no clock.
"""

import heapq
from dataclasses import dataclass

from darkwake.domain.models import PositionReport
from darkwake.tracking.dedupe import fingerprint
from darkwake.tracking.snapshot import Snapshot, report_from_row, report_row


@dataclass(slots=True)
class _Slot:
    ts: int
    mmsi: int
    seq: int
    # Replaceable in place: heap order depends only on (ts, mmsi, seq), never on the report.
    report: PositionReport

    def __lt__(self, other: "_Slot") -> bool:
        return (self.ts, self.mmsi, self.seq) < (other.ts, other.mmsi, other.seq)


class ReorderBuffer:
    def __init__(self) -> None:
        self._heap: list[_Slot] = []
        self._held: dict[tuple[int, int], _Slot] = {}  # (mmsi, ts) -> its slot in the heap
        # Last tie-break; (ts, mmsi) is already unique among held fixes. A plain int (not
        # itertools.count) so a checkpoint can record it without consuming a value.
        self._next_seq = 0
        self._last_released: dict[int, int] = {}  # mmsi -> ts_ms of its newest released fix

    def __len__(self) -> int:
        return len(self._heap)

    def is_late(self, report: PositionReport) -> bool:
        last = self._last_released.get(report.mmsi)
        # `<=`, not `<`: an equal timestamp is a repeat of a released fix. Releasing it
        # would give the detectors a zero time step.
        return last is not None and report.ts_ms <= last

    def holds(self, report: PositionReport) -> bool:
        """Is a fix for this vessel and second already waiting in the buffer?"""
        return (report.mmsi, report.ts_ms) in self._held

    def add(self, report: PositionReport) -> None:
        """Buffer a fix. The caller checked :meth:`holds`: one fix per (mmsi, ts)."""
        slot = _Slot(report.ts_ms, report.mmsi, self._next_seq, report)
        self._next_seq += 1
        self._held[(report.mmsi, report.ts_ms)] = slot
        heapq.heappush(self._heap, slot)

    def supersede(self, report: PositionReport) -> bool:
        """Swap in ``report`` if it beats the held copy; True if it did.

        Does nothing if no copy is held (it was already released: too late to matter).
        """
        slot = self._held.get((report.mmsi, report.ts_ms))
        if slot is None or fingerprint(report) >= fingerprint(slot.report):
            return False
        slot.report = report
        return True

    def release(self, watermark_ms: int) -> list[PositionReport]:
        """Pop every buffered fix with ``ts <= watermark``, oldest first."""
        out: list[PositionReport] = []
        while self._heap and self._heap[0].ts <= watermark_ms:
            out.append(self._pop())
        return out

    def drain(self) -> list[PositionReport]:
        """Release everything, oldest first: end of a finite input, nothing more is coming."""
        out: list[PositionReport] = []
        while self._heap:
            out.append(self._pop())
        return out

    def _pop(self) -> PositionReport:
        slot = heapq.heappop(self._heap)
        del self._held[(slot.mmsi, slot.ts)]
        self._last_released[slot.mmsi] = slot.ts
        return slot.report

    # ------------------------------------------------------------------ checkpoint (§5.2)

    def snapshot(self) -> Snapshot:
        return {
            # Heap order is a total order on (ts, mmsi, seq), so the list order is irrelevant:
            # heapify on restore pops exactly the same sequence.
            "held": [[s.seq, *report_row(s.report)] for s in self._heap],
            "next_seq": self._next_seq,
            "last_released": [[m, ts] for m, ts in self._last_released.items()],
        }

    def restore(self, data: Snapshot) -> None:
        self._heap = []
        self._held = {}
        for seq, *row in data["held"]:
            report = report_from_row(row)
            slot = _Slot(report.ts_ms, report.mmsi, int(seq), report)
            self._heap.append(slot)
            self._held[(report.mmsi, report.ts_ms)] = slot
        heapq.heapify(self._heap)
        self._next_seq = int(data["next_seq"])
        self._last_released = {int(m): int(ts) for m, ts in data["last_released"]}
