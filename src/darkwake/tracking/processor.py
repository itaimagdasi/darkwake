"""One shard's whole per-vessel pipeline as a single pure state machine (DESIGN §4).

    pos ──► dedupe ──► reorder ──(released, event-time order)──► Spoof ──► Gap
                          └──► Late ──────────────────────────────────────────► store
    wm  ──► W moves ──► reorder releases ──► Spoof ──► Gap ──► gap deadlines fire

Each message goes in, and its *effects* come out: fixes to store and anomaly events to
write, in the order they happened. The shell (``services.tracker``) does the I/O and,
after committing, checkpoints :meth:`ShardProcessor.snapshot` together with the XACK. A
restart then resumes from exactly the state the acknowledged messages produced (§5.2).

**Spoof holds defer gap deadlines per vessel, never per shard.** The spoof detector holds
a jump candidate until the next fix judges it (§6.1), so the gap detector sees that fix
late. Left alone, it could open a gap for a vessel whose next fix is merely held back, and
close it again as soon as the fix is accepted: a false, short OPEN/CLOSE pair. So the gap
detector runs on the shard's ``W`` as usual, but a due deadline of a vessel that is
*currently holding* is kept back until the hold resolves. Then ``GapDetector.on_fix``
re-arms it (the vessel was not silent) or opens the gap itself with the same
``deadline_ms`` (it was). Same events, and only the holding vessel waits.

The first version clamped the whole shard's gap clock to ``min(W, oldest held fix)``. On
the 6 h replay that gave the same events but stalled a shard's gap clock by up to 56 min
behind one silent vessel (head-of-line blocking): 4 of 81 gap alerts came late, the worst
by 28 min. Per vessel, none is delayed.

What is stored (D5, DESIGN §5.1) is decided after the detectors, and each row says why (``kind``):

- ``SAMPLED``: the first accepted fix of each vessel's 10 s event-time bucket;
- ``ANCHOR``: every fix an event refers to, whatever its bucket: Gap's last-seen and
  reappearance fixes, Spoof's p1, p2 and p3 of a TELEPORT;
- ``LATE``: a fix that arrived behind a newer one of its vessel (never shown to a detector);
- ``GLITCH``: a rejected single-point outlier, kept as evidence and kept out of the track.

Fixes left unresolved at the end of input are counted, not stored: they were never decided.
The sampler's per-vessel state is checkpointed with the rest, so the stored rows do not
depend on where the process was restarted.

Pure: no I/O, no clock.
"""

from collections.abc import Mapping
from dataclasses import dataclass, field

from darkwake.detectors.gap import (
    Coverage,
    GapClosed,
    GapConfig,
    GapDetector,
    GapOpened,
    GapOutput,
)
from darkwake.detectors.gap_events import gap_close_event, gap_open_event
from darkwake.detectors.spoof import (
    Accepted,
    Glitch,
    SpoofConfig,
    SpoofDetector,
    SpoofOutput,
    Teleport,
    Unresolved,
)
from darkwake.detectors.spoof_events import teleport_event
from darkwake.domain.events import AnomalyEvent
from darkwake.domain.models import PositionKind, PositionReport, StoredFix
from darkwake.tracking.pipeline import Late, Output, ShardPipeline
from darkwake.tracking.sampler import DEFAULT_BUCKET_MS, TrackSampler
from darkwake.tracking.slow import DEFAULT_INTERVAL_MS, DEFAULT_MAX_SOG_KN, SlowSampler
from darkwake.tracking.snapshot import SNAPSHOT_VERSION, Snapshot, SnapshotVersionError


@dataclass
class Effects:
    """What a run of messages asks the shell to do, in order. Appended to, then taken."""

    positions: list[StoredFix] = field(default_factory=list)
    events: list[AnomalyEvent] = field(default_factory=list)
    # Accepted fixes of slow vessels, for the rendezvous stage (§6.3). Not database writes:
    # they go to ``positions.slow``, so they are not part of ``bool(effects)``.
    slow: list[PositionReport] = field(default_factory=list)

    def __bool__(self) -> bool:
        """Is there anything to write to the database?"""
        return bool(self.positions or self.events)


@dataclass
class ProcessorStats:
    accepted: int = 0  # fixes the detectors accepted: what Phase 1 stored, all of them
    glitches: int = 0
    unresolved_dropped: int = 0
    # Fixes the policy asked to store, by reason. Counts requests: a fix that is both sampled
    # and an anchor is asked for twice and stored once (``ON CONFLICT DO NOTHING``).
    stored: dict[PositionKind, int] = field(default_factory=dict)


@dataclass(frozen=True, slots=True)
class ProcessorConfig:
    allowed_lateness_ms: int = 60_000
    dedupe_window: int = 32
    spoof: SpoofConfig = field(default_factory=SpoofConfig)
    gap: GapConfig = field(default_factory=GapConfig)
    sample_bucket_ms: int = DEFAULT_BUCKET_MS  # D5: one stored fix per vessel per bucket
    slow_interval_ms: int = DEFAULT_INTERVAL_MS  # §6.3: one forwarded sample per vessel per this
    slow_max_sog_kn: float = DEFAULT_MAX_SOG_KN  # ... and only at or below this speed


class ShardProcessor:
    def __init__(self, config: ProcessorConfig, coverage: Coverage | None = None) -> None:
        self.config = config
        self.pipeline = ShardPipeline(config.allowed_lateness_ms, config.dedupe_window)
        self.spoof = SpoofDetector(config.spoof)
        self.gap = GapDetector(config.gap, coverage)
        self.sampler = TrackSampler(config.sample_bucket_ms)
        self.slow = SlowSampler(config.slow_interval_ms, config.slow_max_sog_kn)
        self.stats = ProcessorStats()

    @property
    def watermark_ms(self) -> int | None:
        return self.pipeline.watermark_ms

    def gap_deferred(self) -> Mapping[int, int]:
        """Vessels whose due gap deadlines must wait: those with a fix held by Spoof."""
        return self.spoof.holding

    def on_position(self, report: PositionReport, out: Effects) -> None:
        self._released(self.pipeline.on_position(report), out)
        self._tick(out)

    def on_watermark(self, ts_ms: int, out: Effects) -> None:
        self._released(self.pipeline.on_watermark(ts_ms), out)
        self._tick(out)

    def drain(self, out: Effects) -> None:
        """End of a finite input (replay, tests): flush every buffer, decide nothing more.

        No "end of time" watermark: gaps open only where the real ``W`` says so (§4).
        """
        self._released(self.pipeline.drain(), out)
        for s in self.spoof.drain():
            self._spoof_output(s, out)
        self._tick(out)

    # ------------------------------------------------------------------ checkpoint (§5.2)

    def snapshot(self) -> Snapshot:
        return {
            "v": SNAPSHOT_VERSION,
            "pipeline": self.pipeline.snapshot(),
            "spoof": self.spoof.snapshot(),
            "gap": self.gap.snapshot(),
            "sampler": self.sampler.snapshot(),
            "slow": self.slow.snapshot(),
        }

    def restore(self, data: Snapshot) -> None:
        if data.get("v") != SNAPSHOT_VERSION:
            raise SnapshotVersionError(f"snapshot v={data.get('v')!r}, need {SNAPSHOT_VERSION}")
        self.pipeline.restore(data["pipeline"])
        self.spoof.restore(data["spoof"])
        self.gap.restore(data["gap"])
        self.sampler.restore(data["sampler"])
        self.slow.restore(data["slow"])

    # ------------------------------------------------------------------ internals

    def _released(self, outputs: list[Output], out: Effects) -> None:
        # Gap contract: fixes a message released go in before the watermark that released
        # them (``_tick``), so a fix past its own deadline self-opens, then closes.
        for o in outputs:
            if isinstance(o, Late):
                self._store(o.report, PositionKind.LATE, out)
                continue
            for s in self.spoof.on_fix(o.report):
                self._spoof_output(s, out)

    def _spoof_output(self, s: SpoofOutput, out: Effects) -> None:
        match s:
            case Accepted(report=r):
                self.stats.accepted += 1
                # Anchors first: a fix an event points at is labelled as such, and the first
                # reason wins when the row is written (``ON CONFLICT DO NOTHING``).
                for g in self.gap.on_fix(r):
                    self._gap_output(g, out)
                if self.sampler.admit(r):
                    self._store(r, PositionKind.SAMPLED, out)
                if self.slow.admit(r):
                    out.slow.append(r)
            case Teleport():
                out.events.append(teleport_event(s, self.config.spoof))
                for p in (s.from_fix, s.to_fix, s.confirm_fix):  # p1, p2, p3
                    if p is not None:
                        self._store(p, PositionKind.ANCHOR, out)
            case Glitch(report=r):
                self.stats.glitches += 1
                self._store(r, PositionKind.GLITCH, out)
            case Unresolved():
                self.stats.unresolved_dropped += 1

    def _tick(self, out: Effects) -> None:
        w = self.pipeline.watermark_ms
        if w is None:
            return
        for g in self.gap.on_watermark(w, self.gap_deferred()):
            self._gap_output(g, out)

    def _gap_output(self, g: GapOutput, out: Effects) -> None:
        # The event and the fixes it points at go out together (D5 rule 3): a DARK_GAP is
        # drawn from its last-seen fix to its reappearance fix, sampled or not.
        if isinstance(g, GapOpened):
            out.events.append(gap_open_event(g, self.config.gap))
            self._store(g.last, PositionKind.ANCHOR, out)
            return
        assert isinstance(g, GapClosed)
        out.events.append(gap_close_event(g, self.config.gap))
        self._store(g.from_fix, PositionKind.ANCHOR, out)
        self._store(g.to_fix, PositionKind.ANCHOR, out)

    def _store(self, report: PositionReport, kind: PositionKind, out: Effects) -> None:
        out.positions.append(StoredFix(report, kind))
        self.stats.stored[kind] = self.stats.stored.get(kind, 0) + 1
