"""Deadline heap with lazy deletion (DESIGN §4).

Event-time timers: "at event time T, do X for key K unless K has news before then". Used
for gap deadlines, where *no message arrives* to trigger the work: the watermark moving
past T is the trigger.

A min-heap cannot remove from the middle cheaply, and every new fix of a vessel makes its
old deadline obsolete. So nothing is removed. Each key carries a *version*; every
``schedule`` or ``cancel`` bumps it, and heap entries remember the version they were pushed
with. ``pop_due`` discards entries whose version is no longer current: O(1) to invalidate,
the O(log n) pop is paid later and only once per entry.

    schedule(k, 100)   heap: (100, k, v1)            live: k -> v1
    schedule(k, 160)   heap: (100, k, v1) (160, k, v2)   live: k -> v2     # v1 now stale
    pop_due(130)       discards (100, k, v1) silently; nothing is due
    pop_due(170)       returns [(160, k)]

Cost of the laziness: stale entries sit in the heap until their own deadline passes, so
without a fix its size would be *schedules per deadline interval*, not live keys (measured:
3,000 vessels reporting every 10 s with a 30 min deadline -> 558 k entries for 3 k live). So
``schedule`` rebuilds the heap from the live entries once stale ones outnumber them
``_COMPACT_RATIO`` to one: O(live) work, paid at most once per ``3 * live`` schedules, i.e.
O(1) amortised. The heap's order is a total order on ``(deadline, key, version)``, so what
``pop_due`` returns is identical with or without compaction.

Order of equal deadlines is by key, so what fires together fires in the same order on every
replay (P3). Pure: no I/O, no clock.
"""

import heapq
from typing import Final

from darkwake.tracking.snapshot import Snapshot

_COMPACT_RATIO: Final = 4  # rebuild when entries > ratio * live ...
_COMPACT_FLOOR: Final = 1024  # ... and there are at least this many (small heaps: don't bother)


class DeadlineHeap:
    def __init__(self) -> None:
        # (deadline_ms, key, version): tuples compare field by field, so ties break by key.
        self._heap: list[tuple[int, int, int]] = []
        self._live: dict[int, tuple[int, int]] = {}  # key -> (version, deadline_ms)
        self._version = 0  # global counter: unique per schedule, no per-key bookkeeping

    def __len__(self) -> int:
        """Live deadlines, i.e. keys that will fire if nothing changes."""
        return len(self._live)

    @property
    def entries(self) -> int:
        """Heap entries including stale ones."""
        return len(self._heap)

    @property
    def stale(self) -> int:
        return len(self._heap) - len(self._live)

    def deadline_of(self, key: int) -> int | None:
        live = self._live.get(key)
        return None if live is None else live[1]

    def schedule(self, key: int, deadline_ms: int) -> None:
        """Set ``key``'s deadline, replacing any earlier one."""
        self._version += 1
        self._live[key] = (self._version, deadline_ms)
        heapq.heappush(self._heap, (deadline_ms, key, self._version))
        if len(self._heap) > max(_COMPACT_FLOOR, _COMPACT_RATIO * len(self._live)):
            self._compact()

    def _compact(self) -> None:
        self._heap = [(d, k, v) for k, (v, d) in self._live.items()]
        heapq.heapify(self._heap)

    def cancel(self, key: int) -> None:
        """Forget ``key``'s deadline. Its heap entry stays until popped, then is ignored."""
        self._live.pop(key, None)

    def pop_due(self, now_ms: int) -> list[tuple[int, int]]:
        """Every live ``(deadline_ms, key)`` with ``deadline_ms <= now_ms``, in order.

        Fired keys are removed: a deadline fires at most once per ``schedule``.
        """
        due: list[tuple[int, int]] = []
        while self._heap and self._heap[0][0] <= now_ms:
            deadline, key, version = heapq.heappop(self._heap)
            live = self._live.get(key)
            if live is None or live[0] != version:
                continue  # superseded or cancelled
            del self._live[key]
            due.append((deadline, key))
        return due

    # ------------------------------------------------------------------ checkpoint (§5.2)

    def snapshot(self) -> Snapshot:
        """Live deadlines only: stale entries are dropped, i.e. the restore is compacted.

        Safe for the same reason compaction is: ``pop_due`` output depends only on the live
        entries, never on the stale ones that would have been skipped.
        """
        return {
            "version": self._version,
            "live": [[k, v, d] for k, (v, d) in self._live.items()],
        }

    def restore(self, data: Snapshot) -> None:
        self._version = int(data["version"])
        self._live = {int(k): (int(v), int(d)) for k, v, d in data["live"]}
        self._compact()
