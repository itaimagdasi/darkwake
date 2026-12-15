"""Spoof detector: impossible speed / teleport, with one-fix-lookahead confirmation (§6.1).

Input is the per-vessel, event-time-ordered stream the reorder buffer releases. For each
vessel the implied speed between consecutive fixes is checked. A *jump candidate* needs
all of: distance > ``min_jump_km`` (so GPS noise at tiny ``dt`` cannot make a huge speed),
speed > the vessel's limit (50 kn, 70 kn for high-speed craft), and ``dt > 0``.

A jump alone is not an alert. The dominant false positive is the single-point GPS glitch,
so the candidate is *held* and the next fix decides:

    p1 ── jump ──► p2 (held)        p3 plausible from p1  -> GLITCH   (p2 dropped, no alert)
                                    p3 plausible from p2  -> TELEPORT (alert, p2 accepted)
                                    neither               -> keep holding; at
                                                             ``confirm_max_fixes`` -> TELEPORT

Cost: a held fix leaves one reporting interval later (seconds underway, minutes at
anchor). That is the price of removing glitches; ``confirmation=False`` turns it off for
the ablation in §8.

Gaps need no special case: 3 h and 100 km is 18 kn, not a jump. Each detector looks only
at its own signal.

Output order is event-time order for ``Accepted`` fixes, which is what the gap detector
(2.4) and the track sink consume. Pure: no I/O, no clock.
"""

from collections.abc import Mapping
from dataclasses import dataclass, field
from typing import Final

from darkwake.domain.geo import haversine_km, implied_speed_kn
from darkwake.domain.models import PositionReport, ShipCategory
from darkwake.tracking.snapshot import Snapshot, report_from_row, report_row

DETECTOR_VERSION: Final = "spoof/1"


@dataclass(frozen=True, slots=True)
class SpoofConfig:
    """Thresholds. Recorded with every alert (§6), so an evaluation knows what produced it."""

    min_jump_km: float = 1.0
    vmax_kn: float = 50.0
    vmax_hsc_kn: float = 70.0
    confirmation: bool = True
    confirm_max_fixes: int = 3  # held fixes before giving up waiting and calling TELEPORT

    def __post_init__(self) -> None:
        if self.min_jump_km < 0 or self.vmax_kn <= 0 or self.vmax_hsc_kn <= 0:
            raise ValueError("thresholds must be positive")
        if self.confirm_max_fixes < 1:
            raise ValueError("confirm_max_fixes must be >= 1")

    def vmax_for(self, category: ShipCategory) -> float:
        return self.vmax_hsc_kn if category is ShipCategory.HSC else self.vmax_kn


@dataclass(frozen=True, slots=True)
class Jump:
    """Measured movement between two fixes."""

    distance_km: float
    implied_kn: float
    vmax_kn: float


@dataclass(frozen=True, slots=True)
class Accepted:
    """A fix that passed: the track, the gap detector and the sink continue with it."""

    report: PositionReport


@dataclass(frozen=True, slots=True)
class Glitch:
    """A single-point (or short-lived) outlier. Dropped from the track, never alerted."""

    report: PositionReport
    anchor: PositionReport  # the last accepted fix it was judged against
    jump: Jump


@dataclass(frozen=True, slots=True)
class Teleport:
    """Confirmed: the vessel really is at ``to_fix`` and could not have travelled there."""

    from_fix: PositionReport
    to_fix: PositionReport
    jump: Jump
    held_fixes: int  # how many fixes it took to confirm (1 with confirmation off)
    confirm_fix: PositionReport | None = None  # p3, the fix that decided it (None: no lookahead)

    @property
    def score(self) -> float:
        return min(1.0, self.jump.implied_kn / (3 * self.jump.vmax_kn))


@dataclass(frozen=True, slots=True)
class Unresolved:
    """Held at end of input with no fix to decide it. Neither alerted nor trusted."""

    report: PositionReport


type SpoofOutput = Accepted | Glitch | Teleport | Unresolved


@dataclass
class SpoofStats:
    accepted: int = 0
    glitches: int = 0
    teleports: int = 0
    unresolved: int = 0


@dataclass
class _Vessel:
    last: PositionReport  # last accepted fix
    held: list[PositionReport] = field(default_factory=list)  # jump candidates, oldest first


class SpoofDetector:
    """One instance per shard; each vessel's state has a single writer."""

    def __init__(self, config: SpoofConfig | None = None) -> None:
        self.config = config or SpoofConfig()
        self.stats = SpoofStats()
        self._vessels: dict[int, _Vessel] = {}
        # mmsi -> ts of its oldest held fix, for vessels holding any. Kept in step with
        # ``_Vessel.held`` so "who is holding?" is O(1) per vessel, not a scan.
        self._holding: dict[int, int] = {}

    @property
    def held(self) -> int:
        return sum(len(v.held) for v in self._vessels.values())

    @property
    def holding(self) -> Mapping[int, int]:
        """Vessels with a fix held back for confirmation (a live view, not a copy).

        Downstream detectors have not seen that fix yet: the gap detector must not call
        such a vessel silent (see ``tracking.processor``).
        """
        return self._holding

    def on_fix(self, report: PositionReport) -> list[SpoofOutput]:
        """Feed one released fix (event-time order per vessel)."""
        v = self._vessels.get(report.mmsi)
        if v is None:
            self._vessels[report.mmsi] = _Vessel(last=report)
            return self._accept([report])
        if not v.held:
            jump = self._jump(v.last, report)
            if jump is None:
                v.last = report
                return self._accept([report])
            if not self.config.confirmation:
                previous, v.last = v.last, report
                return self._teleport(previous, report, jump, 1)
            v.held.append(report)
            self._holding[report.mmsi] = report.ts_ms
            return []
        return self._resolve(v, report)

    def drain(self) -> list[SpoofOutput]:
        """End of a finite input: what is still held can never be decided."""
        out: list[SpoofOutput] = []
        for v in self._vessels.values():
            out.extend(Unresolved(r) for r in v.held)
            self.stats.unresolved += len(v.held)
            v.held.clear()
        self._holding.clear()
        return out

    # ------------------------------------------------------------------ checkpoint (§5.2)

    def snapshot(self) -> Snapshot:
        """``[[mmsi, last, [held, ...]], ...]``. Config and stats are not state: not saved."""
        return [
            [mmsi, report_row(v.last), [report_row(h) for h in v.held]]
            for mmsi, v in self._vessels.items()
        ]

    def restore(self, data: Snapshot) -> None:
        self._vessels = {
            int(mmsi): _Vessel(report_from_row(last), [report_from_row(h) for h in held])
            for mmsi, last, held in data
        }
        self._holding = {m: v.held[0].ts_ms for m, v in self._vessels.items() if v.held}

    # ------------------------------------------------------------------ internals

    def _jump(self, a: PositionReport, b: PositionReport) -> Jump | None:
        """The jump from ``a`` to ``b``, or ``None`` when the move is plausible."""
        dt = b.ts_ms - a.ts_ms
        if dt <= 0:
            return None
        distance = haversine_km(a.lat, a.lon, b.lat, b.lon)
        if distance <= self.config.min_jump_km:
            return None
        speed = implied_speed_kn(distance, dt)
        vmax = self.config.vmax_for(b.ship_category)
        return Jump(distance, speed, vmax) if speed > vmax else None

    def _resolve(self, v: _Vessel, report: PositionReport) -> list[SpoofOutput]:
        anchor = v.last
        if self._jump(anchor, report) is None:  # p3 is plausible from p1: p2.. were outliers
            first = self._jump(anchor, v.held[0])
            assert first is not None  # held fixes are only ever stored after a jump
            out: list[SpoofOutput] = [Glitch(h, anchor, first) for h in v.held]
            self.stats.glitches += len(v.held)
            v.held.clear()
            del self._holding[report.mmsi]
            v.last = report
            return [*out, *self._accept([report])]
        if self._jump(v.held[-1], report) is None or len(v.held) + 1 >= (
            self.config.confirm_max_fixes
        ):
            # p3 is plausible from p2 (the vessel stays at the new place), or we ran out of
            # patience: either way the new location is real.
            first = self._jump(anchor, v.held[0])
            assert first is not None
            fixes = [*v.held, report]
            teleport = Teleport(anchor, v.held[0], first, held_fixes=len(fixes), confirm_fix=report)
            v.held.clear()
            del self._holding[report.mmsi]
            v.last = report
            self.stats.teleports += 1
            return [teleport, *self._accept(fixes)]
        v.held.append(report)
        return []

    def _teleport(
        self, from_fix: PositionReport, to_fix: PositionReport, jump: Jump, held: int
    ) -> list[SpoofOutput]:
        self.stats.teleports += 1
        return [Teleport(from_fix, to_fix, jump, held), *self._accept([to_fix])]

    def _accept(self, reports: list[PositionReport]) -> list[SpoofOutput]:
        self.stats.accepted += len(reports)
        return [Accepted(r) for r in reports]
