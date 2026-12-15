"""Gap detector: a vessel that went dark (DESIGN §6.2).

Input is the per-vessel, event-time-ordered stream of *accepted* fixes (after the spoof
detector) plus the shard watermark. Two things happen:

* **Open.** Every fix that makes its vessel *eligible* arms a deadline ``last_ts + T_GAP``
  in a lazy-deletion heap. The next fix replaces it, so a deadline only survives if the
  vessel stays silent. When the watermark passes it, ``GapOpened`` is emitted at the last
  known position. No message triggers this: silence has no message, the watermark is the
  clock.
* **Close.** The vessel's next accepted fix closes the gap and measures it: duration,
  displacement, implied speed.

Eligibility is judged at the *last* fix, because that is what we know when the deadline
fires. Each rule removes one known false-positive class:

    not track_established   fewer than N fixes in the last hour: at the edge of reception
    slow / speed unknown    < min_sog: anchored, drifting, alongside. (No SOG = cannot say
                            it was moving, so no alert; counted, so the cost is visible.)
    anchored / moored       nav status says it is not going anywhere; reports every 3 min
    low coverage            last fix in a cell where we rarely hear anyone: out of range
    near the replay edge    within ``edge_margin_km`` of our own bbox: it left *our* filter

Determinism (P3): the outcome depends on the data, not on when the shell calls what. If a
fix arrives whose own timestamp is already past the vessel's deadline, ``on_fix`` opens the
gap itself first (at the deadline), so ``Opened`` then ``Closed`` is produced whether or
not ``on_watermark`` ran in between. Contract for the shell: feed the fixes a message
released *before* the watermark that released them.

**Deferred deadlines.** ``on_watermark`` takes ``held_since``: vessels whose next fix
exists but has not been shown yet (the spoof detector holds it for confirmation), with the
time of their oldest held fix. A due deadline that such a fix *predates* is kept, not
fired: the vessel spoke before the deadline, so if the fix is accepted ``on_fix`` re-arms
it (no gap). If the hold resolves the other way, or the next fix shows the silence
outlasted it, ``on_fix`` opens the gap itself with the same ``deadline_ms``. A held fix at
or after the deadline cannot rescue it, so that deadline fires on time. Only the holding
vessel ever waits; every other vessel's deadlines fire on the shard watermark.

Pure: no I/O, no clock.
"""

import math
from collections import deque
from collections.abc import Mapping
from dataclasses import dataclass, field
from enum import StrEnum
from typing import Final, Protocol

from darkwake.domain.geo import EARTH_RADIUS_KM, haversine_km, implied_speed_kn
from darkwake.domain.models import NavStatus, PositionReport
from darkwake.tracking.deadlines import DeadlineHeap
from darkwake.tracking.snapshot import Snapshot, report_from_row, report_row

DETECTOR_VERSION: Final = "gap/1"

KM_PER_DEG: Final = EARTH_RADIUS_KM * math.pi / 180  # one degree of latitude, ~111.2 km
_NOT_UNDERWAY: Final = frozenset({NavStatus.AT_ANCHOR, NavStatus.MOORED})


@dataclass(frozen=True, slots=True)
class BBox:
    """The region the replay was filtered to. WGS84 degrees, API order (§7.1)."""

    min_lon: float
    min_lat: float
    max_lon: float
    max_lat: float

    def __post_init__(self) -> None:
        if not (self.min_lon < self.max_lon and self.min_lat < self.max_lat):
            raise ValueError("bbox must have min < max on both axes")

    def edge_distance_km(self, lat: float, lon: float) -> float:
        """Distance to the nearest edge; negative when outside.

        Flat-earth approximation: exact enough for a margin of a few km to tens of km, and
        it is only ever compared with that margin.
        """
        dy = min(lat - self.min_lat, self.max_lat - lat) * KM_PER_DEG
        dx = min(lon - self.min_lon, self.max_lon - lon) * KM_PER_DEG * math.cos(math.radians(lat))
        return min(dx, dy)


class Coverage(Protocol):
    """How well terrestrial receivers hear this place, 0 (never) to 1 (always).

    Built offline from a *different* day than the one under test (§6.2); the detector only
    needs the lookup, so it stays pure and the H3 dependency stays out of it.
    """

    def confidence(self, lat: float, lon: float) -> float: ...


class FullCoverage:
    """The no-mask default: every place is fully covered."""

    def confidence(self, lat: float, lon: float) -> float:
        return 1.0


class Ineligible(StrEnum):
    """Why a fix did not arm a deadline. Counted, so each rule's cost is measurable."""

    NOT_ESTABLISHED = "NOT_ESTABLISHED"
    SLOW_OR_UNKNOWN_SPEED = "SLOW_OR_UNKNOWN_SPEED"
    ANCHORED_OR_MOORED = "ANCHORED_OR_MOORED"
    LOW_COVERAGE = "LOW_COVERAGE"
    NEAR_EDGE = "NEAR_EDGE"


@dataclass(frozen=True, slots=True)
class GapConfig:
    """Thresholds. Recorded with every alert (§6), so an evaluation knows what produced it."""

    gap_ms: int = 30 * 60_000
    track_min_fixes: int = 10
    track_window_ms: int = 60 * 60_000
    min_sog_kn: float = 2.0
    edge_margin_km: float = 10.0
    bbox: BBox | None = None  # None = no edge rule (nothing to measure the margin from)
    coverage_min: float = 0.5
    use_coverage: bool = True  # False = the "coverage mask off" ablation of §8

    def __post_init__(self) -> None:
        if self.gap_ms <= 0 or self.track_window_ms <= 0:
            raise ValueError("gap_ms and track_window_ms must be positive")
        if self.track_min_fixes < 1:
            raise ValueError("track_min_fixes must be >= 1")
        if self.min_sog_kn < 0 or self.edge_margin_km < 0:
            raise ValueError("min_sog_kn and edge_margin_km must be >= 0")
        if not 0.0 <= self.coverage_min <= 1.0:
            raise ValueError("coverage_min must be in [0, 1]")


@dataclass(frozen=True, slots=True)
class GapOpened:
    """The watermark passed the deadline: ``last`` is the last fix we saw."""

    last: PositionReport
    deadline_ms: int
    confidence: float  # coverage at ``last``; scales the score

    @property
    def score(self) -> float:
        # At open the gap is exactly the threshold long: duration / (4 * T_GAP) = 1/4.
        return 0.25 * self.confidence


@dataclass(frozen=True, slots=True)
class GapClosed:
    """The vessel reappeared at ``to_fix``."""

    from_fix: PositionReport
    to_fix: PositionReport
    duration_ms: int
    displacement_km: float
    implied_kn: float  # straight-line speed over the whole gap: a lower bound on real speed
    confidence: float
    gap_ms: int  # the threshold in force, for the score

    @property
    def score(self) -> float:
        return min(1.0, self.duration_ms / (4 * self.gap_ms)) * self.confidence


type GapOutput = GapOpened | GapClosed


@dataclass
class GapStats:
    fixes: int = 0
    armed: int = 0  # fixes that were eligible and (re)set a deadline
    opened: int = 0
    closed: int = 0
    out_of_order: int = 0  # contract violations: ignored, never crash the shard
    deferred: int = 0  # due deadlines kept back because the vessel had a fix held upstream
    ineligible: dict[Ineligible, int] = field(default_factory=dict)


@dataclass
class _Open:
    last: PositionReport
    confidence: float


@dataclass
class _Vessel:
    last: PositionReport
    recent_ts: deque[int]  # timestamps of the newest ``track_min_fixes`` fixes
    confidence: float = 1.0  # coverage at ``last``, taken when the deadline was armed
    gap: _Open | None = None


class GapDetector:
    """One instance per shard; each vessel's state has a single writer."""

    def __init__(self, config: GapConfig | None = None, coverage: Coverage | None = None) -> None:
        self.config = config or GapConfig()
        self.stats = GapStats()
        self._coverage: Coverage = coverage or FullCoverage()
        self._vessels: dict[int, _Vessel] = {}
        self._deadlines = DeadlineHeap()

    @property
    def open_gaps(self) -> int:
        return sum(1 for v in self._vessels.values() if v.gap is not None)

    @property
    def armed(self) -> int:
        """Vessels with a live deadline."""
        return len(self._deadlines)

    @property
    def heap_entries(self) -> int:
        """Deadline heap size including lazily-deleted entries (a metric, not a count)."""
        return self._deadlines.entries

    def on_fix(self, report: PositionReport) -> list[GapOutput]:
        """Feed one accepted fix (event-time order per vessel)."""
        self.stats.fixes += 1
        v = self._vessels.get(report.mmsi)
        if v is None:
            v = _Vessel(report, deque(maxlen=self.config.track_min_fixes))
            self._vessels[report.mmsi] = v
            self._observe(v, report)
            return []
        if report.ts_ms <= v.last.ts_ms:
            self.stats.out_of_order += 1
            return []
        out: list[GapOutput] = []
        deadline = self._deadlines.deadline_of(report.mmsi)
        if v.gap is None and deadline is not None and report.ts_ms >= deadline:
            # The silence already outlasted the threshold; the watermark just has not been
            # reported yet. Open it here so the result does not depend on call order.
            self._deadlines.cancel(report.mmsi)
            out.append(self._open(v, deadline))
        if v.gap is not None:
            out.append(self._close(v, report))
        v.last = report
        self._observe(v, report)
        return out

    def on_watermark(
        self, watermark_ms: int, held_since: Mapping[int, int] | None = None
    ) -> list[GapOutput]:
        """The shard watermark moved: open every gap whose deadline it has passed.

        ``held_since`` maps a vessel to the time of its oldest fix held upstream. Such a
        vessel keeps a due deadline *older* than that fix (see the module docstring).
        """
        out: list[GapOutput] = []
        kept: list[tuple[int, int]] = []
        for deadline, mmsi in self._deadlines.pop_due(watermark_ms):
            since = None if held_since is None else held_since.get(mmsi)
            if since is not None and since < deadline:
                kept.append((deadline, mmsi))
                continue
            out.append(self._open(self._vessels[mmsi], deadline))
        # Re-armed after the loop: pushed inside it, they would be due again at once.
        for deadline, mmsi in kept:
            self._deadlines.schedule(mmsi, deadline)
        self.stats.deferred += len(kept)
        return out

    # ------------------------------------------------------------------ checkpoint (§5.2)

    def snapshot(self) -> Snapshot:
        """Vessels and live deadlines. Config, coverage and stats are not state: not saved."""
        return {
            "vessels": [
                [
                    mmsi,
                    report_row(v.last),
                    list(v.recent_ts),
                    v.confidence,
                    None if v.gap is None else [report_row(v.gap.last), v.gap.confidence],
                ]
                for mmsi, v in self._vessels.items()
            ],
            "deadlines": self._deadlines.snapshot(),
        }

    def restore(self, data: Snapshot) -> None:
        n = self.config.track_min_fixes
        self._vessels = {}
        for mmsi, last, recent, confidence, gap in data["vessels"]:
            self._vessels[int(mmsi)] = _Vessel(
                last=report_from_row(last),
                recent_ts=deque((int(t) for t in recent), maxlen=n),
                confidence=float(confidence),
                gap=None if gap is None else _Open(report_from_row(gap[0]), float(gap[1])),
            )
        self._deadlines = DeadlineHeap()
        self._deadlines.restore(data["deadlines"])

    # ------------------------------------------------------------------ internals

    def _open(self, v: _Vessel, deadline_ms: int) -> GapOpened:
        v.gap = _Open(v.last, v.confidence)
        self.stats.opened += 1
        return GapOpened(v.last, deadline_ms, v.confidence)

    def _close(self, v: _Vessel, report: PositionReport) -> GapClosed:
        assert v.gap is not None
        a = v.gap.last
        duration = report.ts_ms - a.ts_ms
        distance = haversine_km(a.lat, a.lon, report.lat, report.lon)
        v.gap = None
        self.stats.closed += 1
        return GapClosed(
            from_fix=a,
            to_fix=report,
            duration_ms=duration,
            displacement_km=distance,
            implied_kn=implied_speed_kn(distance, duration),
            confidence=v.confidence,
            gap_ms=self.config.gap_ms,
        )

    def _observe(self, v: _Vessel, report: PositionReport) -> None:
        """Record the fix, then arm or cancel the vessel's deadline."""
        v.recent_ts.append(report.ts_ms)
        reason, confidence = self._ineligible(v, report)
        if reason is not None:
            self._deadlines.cancel(report.mmsi)
            self.stats.ineligible[reason] = self.stats.ineligible.get(reason, 0) + 1
            return
        v.confidence = confidence
        self._deadlines.schedule(report.mmsi, report.ts_ms + self.config.gap_ms)
        self.stats.armed += 1

    def _ineligible(self, v: _Vessel, r: PositionReport) -> tuple[Ineligible | None, float]:
        """First rule that rules the fix out, in order of cheapness, plus its coverage."""
        c = self.config
        ts = v.recent_ts
        if len(ts) < c.track_min_fixes or ts[-1] - ts[0] > c.track_window_ms:
            return Ineligible.NOT_ESTABLISHED, 0.0
        if r.sog_kn is None or r.sog_kn < c.min_sog_kn:
            return Ineligible.SLOW_OR_UNKNOWN_SPEED, 0.0
        if r.nav_status in _NOT_UNDERWAY:
            return Ineligible.ANCHORED_OR_MOORED, 0.0
        confidence = 1.0
        if c.use_coverage:
            confidence = self._coverage.confidence(r.lat, r.lon)
            if confidence < c.coverage_min:
                return Ineligible.LOW_COVERAGE, confidence
        if c.bbox is not None and c.bbox.edge_distance_km(r.lat, r.lon) <= c.edge_margin_km:
            return Ineligible.NEAR_EDGE, confidence
        return None, confidence
