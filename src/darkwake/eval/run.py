"""The whole engine, in one process, with no Redis and no Postgres (DESIGN §8, P2/P3).

    heartbeats + positions ──► per-shard ``ShardProcessor`` ──► events
                                     │ slow samples + W_k
                                     └──► ``RendezvousDetector`` (min over shards) ──► events

This is the same pure core the services wrap, wired the way they wire it: the shard of a fix
is ``crc32(mmsi) % K``, every shard sees every heartbeat, a tracker forwards a fix's slow
samples before its ``W_k``, and the stage's clock is the minimum ``W_k``. The shells add
leases, checkpoints and I/O around that and change no outcome (P3), which is what lets an
evaluation of 2 M fixes run in minutes on a laptop. What it does *not* exercise is the
transport; the integration tests do.

Events are recorded when they come out, with the newest event time the input had reached at
that moment (``emitted_at``): the event-time delay between an anomaly and its alert, which is
what "detection latency" means (§8). Wall time appears nowhere in a result except
``elapsed_s``, a metric.
"""

import time
from collections.abc import Iterable, Iterator
from dataclasses import dataclass, field

from darkwake.config import Settings
from darkwake.detectors.gap import Coverage
from darkwake.detectors.rendezvous import PairClosed, PairOpened, RendezvousDetector
from darkwake.detectors.rendezvous_events import rendezvous_close_event, rendezvous_open_event
from darkwake.domain.events import AnomalyEvent, AnomalyStatus, AnomalyType, JsonValue
from darkwake.domain.models import PositionReport
from darkwake.ingest.dma_csv import Rejected, read_dma_csv
from darkwake.ingest.watermarks import WatermarkEmitter
from darkwake.services.rendezvous import rendezvous_config
from darkwake.services.tracker import processor_config
from darkwake.stream.sharding import shard_for
from darkwake.tracking.processor import Effects, ShardProcessor

type Message = PositionReport | int  # an int is a ``wm`` heartbeat's event time


def messages_from_csv(lines: Iterable[str], watermark_interval_ms: int) -> Iterator[Message]:
    """What the ingestor would put on the streams: positions, and heartbeats between them."""
    emitter = WatermarkEmitter(watermark_interval_ms)
    for parsed in read_dma_csv(lines):
        if isinstance(parsed, Rejected):
            continue
        beat = emitter.observe(parsed.ts_ms)
        if beat is not None:
            yield beat
        yield parsed


@dataclass
class RunResult:
    """Final state of every event key, and when each first came out."""

    events: dict[str, AnomalyEvent] = field(default_factory=dict)  # CLOSED replaces OPEN
    emitted_at_ms: dict[str, int] = field(default_factory=dict)  # first emission, event time
    positions: int = 0
    vessels: int = 0
    vessel_hours: float = 0.0  # sum over vessels of (last fix - first fix)
    glitches: int = 0
    late: int = 0
    elapsed_s: float = 0.0

    def count_by_type(self) -> dict[str, int]:
        out: dict[str, int] = {}
        for e in self.events.values():
            out[e.type.value] = out.get(e.type.value, 0) + 1
        return dict(sorted(out.items()))

    @property
    def positions_per_s(self) -> float:
        return self.positions / self.elapsed_s if self.elapsed_s else 0.0


def run_messages(
    messages: Iterable[Message], settings: Settings, coverage: Coverage | None = None
) -> RunResult:
    started = time.perf_counter()
    k_total = settings.shard_count
    config = processor_config(settings)
    shards = [ShardProcessor(config, coverage) for _ in range(k_total)]
    stage = RendezvousDetector(rendezvous_config(settings), k_total)
    forwarded: list[int | None] = [None] * k_total
    spans: dict[int, list[int]] = {}
    result = RunResult()
    clock = 0
    out = Effects()

    def record(event: AnomalyEvent) -> None:
        previous = result.events.get(event.key)
        if previous is None:
            result.emitted_at_ms[event.key] = clock
        if previous is None or event.status is AnomalyStatus.CLOSED:
            result.events[event.key] = event

    def after(k: int) -> None:
        for event in out.events:
            record(event)
        for sample in out.slow:  # before W_k: what the tracker's batch does
            stage.on_sample(sample)
        out.events.clear()
        out.positions.clear()
        out.slow.clear()
        w = shards[k].watermark_ms
        if w is not None and w != forwarded[k]:
            forwarded[k] = w
            for o in stage.on_watermark(k, w):
                _stage_event(o)

    def _stage_event(o: PairOpened | PairClosed) -> None:
        if isinstance(o, PairOpened):
            record(rendezvous_open_event(o, stage.config))
        else:
            record(rendezvous_close_event(o, stage.config))

    for message in messages:
        if isinstance(message, int):
            clock = max(clock, message)
            for k, shard in enumerate(shards):
                shard.on_watermark(message, out)
                after(k)
            continue
        clock = max(clock, message.ts_ms)
        result.positions += 1
        span = spans.get(message.mmsi)
        if span is None:
            spans[message.mmsi] = [message.ts_ms, message.ts_ms]
        elif message.ts_ms > span[1]:
            span[1] = message.ts_ms
        k = shard_for(message.mmsi, k_total)
        shards[k].on_position(message, out)
        after(k)
    for k, shard in enumerate(
        shards
    ):  # a finite input ends with drain(), as ``track --until-idle``
        shard.drain(out)
        after(k)

    result.vessels = len(spans)
    result.vessel_hours = sum(s[1] - s[0] for s in spans.values()) / 3_600_000
    result.glitches = sum(s.stats.glitches for s in shards)
    result.late = sum(s.pipeline.stats.late for s in shards)
    result.elapsed_s = time.perf_counter() - started
    return result


def result_to_json(result: RunResult) -> dict[str, JsonValue]:
    """Events with everything scoring needs, so ``eval score`` can run apart from ``eval run``."""
    events: list[JsonValue] = []
    for key in sorted(result.events):
        e = result.events[key]
        events.append(
            {
                "type": e.type.value,
                "status": e.status.value,
                "mmsi": e.mmsi,
                "other_mmsi": e.other_mmsi,
                "start_ts_ms": e.start_ts_ms,
                "end_ts_ms": e.end_ts_ms,
                "score": e.score,
                "geom_wkt": e.geom_wkt,
                "lat": e.lat,
                "lon": e.lon,
                "detector_version": e.detector_version,
                "emitted_at_ms": result.emitted_at_ms[key],
            }
        )
    return {"positions": result.positions, "vessel_hours": result.vessel_hours, "events": events}


def result_from_json(data: dict[str, JsonValue]) -> RunResult:
    result = RunResult(positions=int(str(data["positions"])))
    result.vessel_hours = float(str(data["vessel_hours"]))
    raw = data["events"]
    assert isinstance(raw, list)
    for item in raw:
        assert isinstance(item, dict)
        end, other = item["end_ts_ms"], item["other_mmsi"]
        e = AnomalyEvent(
            type=AnomalyType(str(item["type"])),
            status=AnomalyStatus(str(item["status"])),
            mmsi=int(str(item["mmsi"])),
            other_mmsi=None if other is None else int(str(other)),
            start_ts_ms=int(str(item["start_ts_ms"])),
            end_ts_ms=None if end is None else int(str(end)),
            score=float(str(item["score"])),
            geom_wkt=str(item["geom_wkt"]),
            lat=float(str(item["lat"])),
            lon=float(str(item["lon"])),
            detector_version=str(item["detector_version"]),
        )
        result.events[e.key] = e
        result.emitted_at_ms[e.key] = int(str(item["emitted_at_ms"]))
    return result
