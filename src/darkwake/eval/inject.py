"""Turn a :class:`Plan` into a replayable DMA CSV (DESIGN §8). The shell around ``eval.plan``.

The clean file is streamed row by row and left byte-for-byte alone except for the vessels
the plan touches:

* a **gap** drops that vessel's rows strictly between its last kept and first resumed fix;
* a **teleport** moves its rows from the jump on, a **glitch** only the rows of that second
  (all copies alike, so duplicates stay identical, as two base stations would hear them);
* the synthetic vessel's rows are merged in at their time.

The output is a normal DMA file: the stack's ingestor and the in-process runner read the
same bytes. Rows that do not parse as a vessel position are passed through untouched.

``Disorder`` is separate from the anomalies: it changes *when rows arrive*, never what they
say (§8, "stress, not anomalies"). 5 % of rows are delayed or advanced by up to 30 s and 3 %
are sent twice; the event set must come out the same, which is what the reorder buffer
and the deduper are for.
"""

import contextlib
import csv
import heapq
import random
from collections.abc import Iterable, Iterator
from dataclasses import dataclass
from datetime import UTC, datetime
from typing import Final

from darkwake.domain.models import PositionReport
from darkwake.eval.plan import Plan, Shift
from darkwake.ingest.dma_csv import (
    NAV_STATUS_LABELS,
    SHIP_CATEGORY_LABELS,
    Columns,
    parse_row,
    parse_timestamp_ms,
)

NAV_LABEL: Final = {v: k for k, v in reversed(NAV_STATUS_LABELS.items())}
SHIP_LABEL: Final = {v: k for k, v in reversed(SHIP_CATEGORY_LABELS.items())}


@dataclass(frozen=True, slots=True)
class Disorder:
    seed: int = 42
    shuffle_frac: float = 0.05
    dup_frac: float = 0.03
    jitter_s: int = 30  # a fix moves by up to this much; must stay under ALLOWED_LATENESS


def format_timestamp(ts_ms: int) -> str:
    return datetime.fromtimestamp(ts_ms // 1000, UTC).strftime("%d/%m/%Y %H:%M:%S")


def report_to_row(r: PositionReport, cols: Columns) -> list[str]:
    row = [""] * cols.width
    row[cols.timestamp] = format_timestamp(r.ts_ms)
    row[cols.mobile] = "Class A"
    row[cols.mmsi] = str(r.mmsi)
    row[cols.lat] = f"{r.lat:.6f}"
    row[cols.lon] = f"{r.lon:.6f}"
    row[cols.nav_status] = NAV_LABEL[r.nav_status]
    row[cols.sog] = "" if r.sog_kn is None else f"{r.sog_kn:.1f}"
    row[cols.cog] = "" if r.cog_deg is None else f"{r.cog_deg:.1f}"
    row[cols.ship_type] = SHIP_LABEL[r.ship_category]
    return row


class _Edits:
    """The plan, indexed by vessel, applied to one parsed row at a time."""

    def __init__(self, plan: Plan, cols: Columns) -> None:
        self._cols = cols
        self._cuts = {c.mmsi: c for c in plan.cuts}
        self._shifts: dict[int, Shift] = {s.mmsi: s for s in plan.shifts}
        self._touched = self._cuts.keys() | self._shifts.keys()

    def apply(self, row: list[str], ts_ms: int, line: int) -> list[str] | None:
        """The edited row, the row itself, or ``None`` when it is deleted."""
        text = row[self._cols.mmsi] if len(row) == self._cols.width else ""
        if not text.isascii() or not text.isdigit() or int(text) not in self._touched:
            return row
        if not isinstance(parse_row(row, self._cols, line), PositionReport):
            return row  # unusable anyway: leave it for the ingestor to reject
        mmsi = int(text)
        cut = self._cuts.get(mmsi)
        if cut is not None:
            return None if cut.last_ts_ms < ts_ms < cut.resume_ts_ms else row
        shift = self._shifts[mmsi]
        hit = ts_ms == shift.at_ms if shift.single else ts_ms >= shift.at_ms
        if not hit:
            return row
        moved = list(row)
        moved[self._cols.lat] = f"{float(row[self._cols.lat]) + shift.dlat:.6f}"
        moved[self._cols.lon] = f"{float(row[self._cols.lon]) + shift.dlon:.6f}"
        return moved


def _timed_rows(
    reader: Iterator[list[str]], cols: Columns, edits: _Edits, line_of: Iterator[int]
) -> Iterator[tuple[int, list[str]]]:
    last_text = ""
    last_ts = 0
    for row in reader:
        line = next(line_of)
        if len(row) == cols.width:
            text = row[cols.timestamp]
            if text != last_text:  # rows share a second: parse each distinct text once
                # An unparseable time keeps the previous one: the row stays where it was.
                with contextlib.suppress(ValueError):
                    last_ts, last_text = parse_timestamp_ms(text), text
        edited = edits.apply(row, last_ts, line)
        if edited is not None:
            yield last_ts, edited


def _disturb(
    rows: Iterable[tuple[int, list[str]]], cfg: Disorder
) -> Iterator[tuple[int, list[str]]]:
    """Arrival order = event time + jitter for a fraction of rows, plus duplicates.

    A bounded buffer is enough: nothing later can arrive before ``ts - jitter``.
    """
    rng = random.Random(cfg.seed)
    jitter_ms = cfg.jitter_s * 1000
    heap: list[tuple[int, int, int, list[str]]] = []
    seq = 0
    for ts, row in rows:
        key = ts
        if rng.random() < cfg.shuffle_frac:
            key += rng.randint(-jitter_ms, jitter_ms)
        seq += 1
        heapq.heappush(heap, (key, seq, ts, row))
        if rng.random() < cfg.dup_frac:
            seq += 1
            heapq.heappush(heap, (key + rng.randint(0, 5000), seq, ts, row))
        while heap and heap[0][0] < ts - jitter_ms:
            _, _, t, r = heapq.heappop(heap)
            yield t, r
    while heap:
        _, _, t, r = heapq.heappop(heap)
        yield t, r


def inject_rows(
    lines: Iterable[str], plan: Plan, disorder: Disorder | None = None
) -> Iterator[list[str]]:
    """The header, then every row of the injected replay, in arrival order."""
    reader = csv.reader(lines)
    header = next(reader)
    cols = Columns.from_header(header)
    yield header
    counter = iter(range(2, 1 << 62))
    real = _timed_rows(reader, cols, _Edits(plan, cols), counter)
    synth = ((r.ts_ms, report_to_row(r, cols)) for r in plan.synthetic)
    merged: Iterator[tuple[int, list[str]]] = heapq.merge(real, synth, key=lambda t: t[0])
    if disorder is not None:
        merged = _disturb(merged, disorder)
    for _, row in merged:
        yield row
