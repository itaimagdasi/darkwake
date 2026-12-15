"""Rendezvous detector: two slow vessels staying close for an hour (DESIGN §6.3).

A pure state machine over the ``positions.slow`` stream. It is fed slow samples and
per-shard watermarks, and acts on **ticks**: every 60 s boundary that ``W_global`` (the
minimum shard watermark, ``tracking.global_watermark``) has passed. Never on arrival, so the
result depends on the data and not on how the shards' entries interleaved (P3).

At a tick ``T`` each vessel is represented by its latest sample with ``ts <= T``:

    snapshot   vessels whose sample is at most ``stale_ms`` (5 min) old, outside ports
    join       ``h3_pairs``: every pair within ``D`` (500 m), same answer as brute force
    pairs      a small state machine per pair, with hysteresis

    (none) ──within D──► CANDIDATE ──continuous >= T_MIN──► OPEN   (emit OPEN)
    CANDIDATE ──absent from the join for 2 ticks──► (none)
    OPEN ──farther than 1.5·D at 2 ticks in a row, or a vessel silent > 10 min──► CLOSED

Hysteresis: a pair is *found* at ``D`` but only *lost* at ``1.5·D``, so two ships drifting
around 500 m cannot flap OPEN/CLOSE. A vessel that speeds up above 3 kn stops being sampled,
which is how a departure usually looks here: its sample ages, and 10 minutes later the pair
closes.

Event time of an event: ``start_ts`` is the first tick of the unbroken run (the key is
``RENDEZVOUS:a:b:start_ts``); OPEN is *emitted* at the first tick ``>= start + T_MIN``;
``end_ts`` is the last tick at which both vessels had a fresh sample (<= 5 min old) within
``1.5·D`` (the last time we saw them together), not the tick at which we noticed they had
gone. After a silent departure it is therefore up to ``stale_ms`` later than the last sample.

Determinism (P3): ticks run in order, pairs in sorted order, and a tick only reads samples
with ``ts <= T``, so a shard that is ahead of the others (its samples already buffered)
cannot change an earlier tick. Duplicate samples and watermarks (at-least-once) are no-ops.
The one known hole: a fix held back by the spoof detector reaches the stage after the
watermark that already passed its time (``late_samples`` counts them); it is kept for later
ticks but the ticks already run are not redone.

Pure: no I/O, no clock.
"""

from bisect import bisect_right, insort
from dataclasses import dataclass, field
from enum import StrEnum
from typing import Final, Protocol

from darkwake.detectors.spatial_index import (
    RENDEZVOUS_D_KM,
    RENDEZVOUS_RES,
    Point,
    h3_pairs,
)
from darkwake.domain.geo import haversine_km
from darkwake.domain.models import PositionReport
from darkwake.tracking.global_watermark import GlobalWatermark
from darkwake.tracking.snapshot import Snapshot, report_from_row, report_row

DETECTOR_VERSION: Final = "rendezvous/1"


class PortMask(Protocol):
    """Is this place a port or quay? Moored ships side by side are not a rendezvous (§6.3.5).

    Built offline together with the coverage mask; the detector only needs the lookup.
    """

    def is_port(self, lat: float, lon: float) -> bool: ...


class NoPorts:
    """The no-mask default: nowhere is a port."""

    def is_port(self, lat: float, lon: float) -> bool:
        return False


@dataclass(frozen=True, slots=True)
class RendezvousConfig:
    """Thresholds. Recorded with every alert (§6), so an evaluation knows what produced it."""

    d_km: float = RENDEZVOUS_D_KM
    res: int = RENDEZVOUS_RES
    t_min_ms: int = 60 * 60_000  # continuous proximity needed before OPEN
    tick_ms: int = 60_000
    stale_ms: int = 5 * 60_000  # older samples do not take part in the join
    close_stale_ms: int = 10 * 60_000  # an OPEN pair whose vessel is silent this long closes
    close_factor: float = 1.5  # leave at close_factor * d_km (hysteresis)
    close_ticks: int = 2  # ... for this many ticks in a row
    candidate_miss_ticks: int = 2  # a candidate absent from the join this many ticks is dropped
    use_hysteresis: bool = True  # False = the ablation of §8: leave at d_km, after one tick

    def __post_init__(self) -> None:
        if self.d_km <= 0 or self.tick_ms < 1 or self.t_min_ms < 1:
            raise ValueError("d_km, tick_ms and t_min_ms must be positive")
        if self.close_factor < 1 or self.close_ticks < 1 or self.candidate_miss_ticks < 1:
            raise ValueError("close_factor >= 1; close_ticks and candidate_miss_ticks >= 1")
        if self.stale_ms > self.close_stale_ms:
            raise ValueError("stale_ms must not exceed close_stale_ms")

    @property
    def leave_km(self) -> float:
        return self.d_km * (self.close_factor if self.use_hysteresis else 1.0)

    @property
    def leave_ticks(self) -> int:
        return self.close_ticks if self.use_hysteresis else 1


class CloseReason(StrEnum):
    DISTANCE = "DISTANCE"  # farther than the leave distance for ``close_ticks`` ticks
    STALE = "STALE"  # a vessel went silent (usually: sailed on, above the slow-sample limit)


@dataclass(frozen=True, slots=True)
class PairOpened:
    a: PositionReport  # the two samples at the tick that opened the pair, mmsi a < b
    b: PositionReport
    start_ts_ms: int  # first tick of the unbroken run: identity of the event
    tick_ms: int  # the tick at which OPEN was decided
    km: float

    @property
    def duration_ms(self) -> int:
        return self.tick_ms - self.start_ts_ms


@dataclass(frozen=True, slots=True)
class PairClosed:
    a: PositionReport  # the two samples at the last tick the pair was still together
    b: PositionReport
    start_ts_ms: int
    end_ts_ms: int  # that last tick
    tick_ms: int  # the tick at which the close was decided
    km: float  # distance at the last tick together
    reason: CloseReason

    @property
    def duration_ms(self) -> int:
        return self.end_ts_ms - self.start_ts_ms


type RendezvousOutput = PairOpened | PairClosed


@dataclass
class RendezvousStats:
    samples: int = 0
    duplicate_samples: int = 0
    late_samples: int = 0  # arrived behind a tick that has already run
    ticks: int = 0
    candidates_started: int = 0
    candidates_dropped: int = 0
    opened: int = 0
    closed: int = 0
    port_excluded: int = 0  # vessel-ticks left out of the join by the port mask


@dataclass
class _Pair:
    start: int  # first tick of the unbroken run
    phase: str = "CANDIDATE"  # "CANDIDATE" | "OPEN"
    misses: int = 0  # CANDIDATE: consecutive ticks absent from the join
    apart: int = 0  # OPEN: consecutive ticks farther than the leave distance
    near_ts: int = 0  # OPEN: last tick the pair was within the leave distance
    near_a: PositionReport | None = None
    near_b: PositionReport | None = None
    near_km: float = 0.0


def _ts(report: PositionReport) -> int:
    return report.ts_ms


def _tick_after(ts_ms: int, tick_ms: int) -> int:
    """The first tick boundary at or after ``ts_ms``."""
    return -(-ts_ms // tick_ms) * tick_ms


@dataclass
class RendezvousDetector:
    config: RendezvousConfig
    shard_count: int
    ports: PortMask = field(default_factory=NoPorts)
    stats: RendezvousStats = field(default_factory=RendezvousStats)

    def __post_init__(self) -> None:
        self._clock = GlobalWatermark(self.shard_count)
        self._samples: dict[int, list[PositionReport]] = {}  # mmsi -> by ts, ascending
        self._pairs: dict[tuple[int, int], _Pair] = {}
        self._last_tick: int | None = None

    # ------------------------------------------------------------------ observers

    @property
    def watermark_ms(self) -> int | None:
        return self._clock.value

    @property
    def last_tick_ms(self) -> int | None:
        return self._last_tick

    @property
    def vessels(self) -> int:
        return len(self._samples)

    @property
    def samples_buffered(self) -> int:
        return sum(len(h) for h in self._samples.values())

    @property
    def open_pairs(self) -> int:
        return sum(1 for p in self._pairs.values() if p.phase == "OPEN")

    @property
    def candidates(self) -> int:
        return sum(1 for p in self._pairs.values() if p.phase == "CANDIDATE")

    # ------------------------------------------------------------------ input

    def on_sample(self, report: PositionReport) -> None:
        """Buffer a slow sample. Nothing happens until a watermark passes a tick."""
        self.stats.samples += 1
        history = self._samples.setdefault(report.mmsi, [])
        i = bisect_right(history, report.ts_ms, key=_ts)
        if i and history[i - 1].ts_ms == report.ts_ms:
            self.stats.duplicate_samples += 1  # redelivery (at-least-once)
            return
        if self._last_tick is not None and report.ts_ms <= self._last_tick:
            self.stats.late_samples += 1
        insort(history, report, key=_ts)

    def on_watermark(self, shard: int, ts_ms: int) -> list[RendezvousOutput]:
        """Shard ``shard`` has sent every sample up to ``ts_ms``: run the ticks that frees."""
        w = self._clock.observe(shard, ts_ms)
        if w is None:
            return []
        cfg = self.config
        if self._last_tick is None:
            # Start at the first tick that has data, a function of the samples at or before
            # ``w`` (all of which have arrived by now), not of when the shards first spoke.
            earliest = min(
                (h[0].ts_ms for h in self._samples.values() if h and h[0].ts_ms <= w),
                default=None,
            )
            if earliest is None:
                return []
            self._last_tick = _tick_after(earliest, cfg.tick_ms) - cfg.tick_ms
        out: list[RendezvousOutput] = []
        tick = self._last_tick + cfg.tick_ms
        while tick <= w:
            self._tick(tick, out)
            self._last_tick = tick
            tick += cfg.tick_ms
        return out

    # ------------------------------------------------------------------ one tick

    def _latest(self, mmsi: int, tick: int) -> PositionReport | None:
        history = self._samples.get(mmsi)
        if not history:
            return None
        i = bisect_right(history, tick, key=_ts)
        return history[i - 1] if i else None

    def _tick(self, tick: int, out: list[RendezvousOutput]) -> None:
        cfg = self.config
        self.stats.ticks += 1
        latest: dict[int, PositionReport] = {}
        for mmsi in sorted(self._samples):
            r = self._latest(mmsi, tick)
            if r is not None:
                latest[mmsi] = r

        points: list[Point] = []
        for mmsi, r in latest.items():
            if tick - r.ts_ms > cfg.stale_ms:
                continue
            if self.ports.is_port(r.lat, r.lon):
                self.stats.port_excluded += 1
                continue
            points.append(Point(mmsi, r.lat, r.lon))
        together = {(p.a, p.b): p.km for p in h3_pairs(points, cfg.d_km, cfg.res)}

        for key, km in sorted(together.items()):
            self._together(key, km, latest, tick, out)
        for key in sorted(k for k in self._pairs if k not in together):
            self._apart(key, latest, tick, out)
        self._prune(tick)

    def _together(
        self,
        key: tuple[int, int],
        km: float,
        latest: dict[int, PositionReport],
        tick: int,
        out: list[RendezvousOutput],
    ) -> None:
        pair = self._pairs.get(key)
        if pair is None:
            pair = self._pairs[key] = _Pair(start=tick)
            self.stats.candidates_started += 1
        a, b = latest[key[0]], latest[key[1]]
        if pair.phase == "CANDIDATE":
            pair.misses = 0
            if tick - pair.start >= self.config.t_min_ms:
                pair.phase = "OPEN"
                self._remember_near(pair, tick, a, b, km)
                self.stats.opened += 1
                out.append(PairOpened(a, b, pair.start, tick, km))
            return
        self._remember_near(pair, tick, a, b, km)

    @staticmethod
    def _remember_near(
        pair: _Pair, tick: int, a: PositionReport, b: PositionReport, km: float
    ) -> None:
        pair.apart = 0
        pair.near_ts, pair.near_a, pair.near_b, pair.near_km = tick, a, b, km

    def _apart(
        self,
        key: tuple[int, int],
        latest: dict[int, PositionReport],
        tick: int,
        out: list[RendezvousOutput],
    ) -> None:
        cfg = self.config
        pair = self._pairs[key]
        if pair.phase == "CANDIDATE":
            pair.misses += 1
            if pair.misses >= cfg.candidate_miss_ticks:
                del self._pairs[key]
                self.stats.candidates_dropped += 1
            return
        a, b = latest.get(key[0]), latest.get(key[1])
        if a is None or b is None or max(tick - a.ts_ms, tick - b.ts_ms) > cfg.close_stale_ms:
            self._close(key, pair, tick, CloseReason.STALE, out)
            return
        km = haversine_km(a.lat, a.lon, b.lat, b.lon)
        if km <= cfg.leave_km:
            # Between D and the leave distance (or in a port): not apart. Only a *fresh* pair
            # moves ``end_ts``: a sample 5-10 min old keeps the pair open (class A at anchor
            # reports every 3 min, so one or two reports can be missing) but is not a sighting.
            if max(tick - a.ts_ms, tick - b.ts_ms) <= cfg.stale_ms:
                self._remember_near(pair, tick, a, b, km)
            return
        pair.apart += 1
        if pair.apart >= cfg.leave_ticks:
            self._close(key, pair, tick, CloseReason.DISTANCE, out)

    def _close(
        self,
        key: tuple[int, int],
        pair: _Pair,
        tick: int,
        reason: CloseReason,
        out: list[RendezvousOutput],
    ) -> None:
        assert pair.near_a is not None
        assert pair.near_b is not None
        del self._pairs[key]
        self.stats.closed += 1
        out.append(
            PairClosed(
                pair.near_a, pair.near_b, pair.start, pair.near_ts, tick, pair.near_km, reason
            )
        )

    def _prune(self, tick: int) -> None:
        """Keep, per vessel, the samples after ``tick`` and the one that stands for ``tick``.

        Older ones can never be "the latest at or before" a later tick. A vessel whose
        newest such sample is already past ``close_stale_ms`` is silent for every purpose:
        both the join (5 min) and an OPEN pair (10 min) treat it as gone, so it is dropped.
        """
        cutoff = tick - self.config.close_stale_ms
        for mmsi in list(self._samples):
            history = self._samples[mmsi]
            i = bisect_right(history, tick, key=_ts)
            keep = history[max(i - 1, 0) :]
            if not any(r.ts_ms > tick for r in keep) and keep and keep[-1].ts_ms < cutoff:
                del self._samples[mmsi]
            else:
                self._samples[mmsi] = keep

    # ------------------------------------------------------------------ checkpoint (§5.2)

    def snapshot(self) -> Snapshot:
        return {
            "v": 1,
            "clock": self._clock.snapshot(),
            "last_tick": self._last_tick,
            "samples": [
                report_row(r) for mmsi in sorted(self._samples) for r in self._samples[mmsi]
            ],
            "pairs": [
                {
                    "a": a,
                    "b": b,
                    "start": p.start,
                    "phase": p.phase,
                    "misses": p.misses,
                    "apart": p.apart,
                    "near_ts": p.near_ts,
                    "near_km": p.near_km,
                    "near": None
                    if p.near_a is None or p.near_b is None
                    else [report_row(p.near_a), report_row(p.near_b)],
                }
                for (a, b), p in sorted(self._pairs.items())
            ],
        }

    def restore(self, data: Snapshot) -> None:
        if data.get("v") != 1:
            raise ValueError(f"rendezvous snapshot v={data.get('v')!r}, need 1")
        self._clock.restore(data["clock"])
        self._last_tick = data["last_tick"]
        self._samples = {}
        for row in data["samples"]:
            r = report_from_row(row)
            self._samples.setdefault(r.mmsi, []).append(r)
        self._pairs = {}
        for p in data["pairs"]:
            near = p["near"]
            self._pairs[(int(p["a"]), int(p["b"]))] = _Pair(
                start=int(p["start"]),
                phase=p["phase"],
                misses=int(p["misses"]),
                apart=int(p["apart"]),
                near_ts=int(p["near_ts"]),
                near_a=None if near is None else report_from_row(near[0]),
                near_b=None if near is None else report_from_row(near[1]),
                near_km=float(p["near_km"]),
            )
