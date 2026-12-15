"""B2: end-to-end latency at a fixed open-loop input rate (DESIGN §9).

Open loop: the producer sends row i at ``t0 + i / rate`` whether or not the trackers keep up,
so a slow system shows up as latency growth and lag, not as a lower offered rate (the
coordinated-omission trap of closed-loop benchmarks). Entries are flushed every 20 ms, so the
producer adds at most that much before a fix reaches Redis.

Latency is ``commit time - ingest_ms`` of every position row that was persisted, observed by the
tracker in ``darkwake_ingest_to_commit_seconds`` and read back from its /metrics. A persisted
fix has been through dedupe, the reorder buffer (which holds it until the shard watermark passes
it: ``ALLOWED_LATENESS`` of *event* time), both detectors, the Postgres transaction and the
checkpoint+ack script. Quantiles come from histogram buckets (x1.6 steps), as Prometheus
computes them.

    uv run python bench/b2_latency.py --replay data/replay/kattegat-2026-12-10T06-12.csv
"""

import argparse
import tempfile
import time
from pathlib import Path
from typing import Any

from common import (
    METRICS_BASE_PORT,
    SHARDS,
    Worker,
    ensure_database,
    head_lines,
    histogram_quantiles,
    machine,
    raw_state,
    redis_client,
    reset,
    start_worker,
    stop_all,
    total,
    wait_drained,
    wait_metrics_up,
    wait_until,
    write_result,
)

from darkwake.config import Settings
from darkwake.ingest.dma_csv import Rejected, read_dma_csv
from darkwake.ingest.watermarks import WatermarkEmitter
from darkwake.stream.producer import ShardedProducer

FLUSH_EVERY_S = 0.02
LATENCY = "darkwake_ingest_to_commit_seconds"


def paced_ingest(replay: Path, rate: float, seconds: float) -> dict[str, Any]:
    """Send ``rate * seconds`` accepted positions on schedule; sample the lag once a second."""
    client = redis_client()
    producer = ShardedProducer(client, SHARDS, batch_size=10_000)  # we flush on our own timer
    emitter = WatermarkEmitter(Settings().watermark_interval_ms)
    want = int(rate * seconds)
    sent = 0
    first_ts: int | None = None
    last_ts = 0
    max_lag = 0
    behind_s = 0.0  # worst lateness of the producer itself: >> 20 ms means it cannot offer `rate`
    started = time.perf_counter()
    last_flush = started
    last_sample = started
    for parsed in read_dma_csv(head_lines(replay, 0)):
        if isinstance(parsed, Rejected):
            continue
        due = started + sent / rate
        now = time.perf_counter()
        if now < due:
            producer.flush()
            last_flush = now
            time.sleep(max(0.0, due - time.perf_counter()))
            now = time.perf_counter()
        behind_s = max(behind_s, now - due)
        if (beat := emitter.observe(parsed.ts_ms)) is not None:
            producer.add_watermark(beat)
        producer.add(parsed)
        sent += 1
        first_ts = parsed.ts_ms if first_ts is None else first_ts
        last_ts = parsed.ts_ms
        if now - last_flush >= FLUSH_EVERY_S:
            producer.flush()
            last_flush = now
        if now - last_sample >= 1.0:
            last_sample = now
            max_lag = max(max_lag, raw_state(client).lag)
        if sent >= want:
            break
    producer.flush()
    elapsed = time.perf_counter() - started
    return {
        "offered_per_s": round(rate),
        "sent": sent,
        "send_seconds": round(elapsed, 1),
        "achieved_per_s": round(sent / elapsed),
        "producer_max_behind_ms": round(behind_s * 1000, 1),
        # Event seconds that went by per wall second: how much faster than real time we ran.
        "event_speedup": round(((last_ts - (first_ts or 0)) / 1000) / elapsed, 1),
        "max_lag_entries": max_lag,
    }


def run_one(
    lateness_ms: int, trackers: int, replay: Path, rate: float, seconds: float, logdir: Path
) -> dict[str, Any]:
    reset()
    workers: list[Worker] = []
    try:
        workers = [
            start_worker(
                "track",
                f"b2-{lateness_ms}-{i}",
                METRICS_BASE_PORT + i,
                logdir,
                {"DARKWAKE_ALLOWED_LATENESS_MS": str(lateness_ms)},
            )
            for i in range(trackers)
        ]
        wait_metrics_up(workers)
        # Start the clock only once every shard has an owner (the first read creates the groups).
        wait_until(
            lambda: total([w.scrape() for w in workers], "darkwake_shards_owned") == SHARDS,
            60,
            "all shards to be owned",
        )
        load = paced_ingest(replay, rate, seconds)
        drained_after = time.monotonic()
        wait_drained(redis_client(), timeout_s=600)
        catch_up_s = time.monotonic() - drained_after
        samples = [w.scrape() for w in workers]
    finally:
        stop_all(workers)
    q = histogram_quantiles(samples, LATENCY, [0.5, 0.95, 0.99])
    return {
        "allowed_lateness_s": lateness_ms / 1000,
        "trackers": trackers,
        **load,
        "catch_up_s": round(catch_up_s, 1),
        "observations": int(total(samples, f"{LATENCY}_count")),
        "latency_ms": {k: None if v is None else round(v * 1000) for k, v in q.items()},
    }


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--replay", type=Path, required=True)
    ap.add_argument("--rate", type=float, default=2000.0, help="offered positions per second")
    ap.add_argument("--seconds", type=float, default=60.0)
    ap.add_argument("--trackers", type=int, default=2)
    ap.add_argument("--lateness-s", type=float, nargs="+", default=[0.0, 10.0, 60.0])
    args = ap.parse_args()

    ensure_database()
    logdir = Path(tempfile.mkdtemp(prefix="b2-"))
    runs = []
    for late in args.lateness_s:
        r = run_one(int(late * 1000), args.trackers, args.replay, args.rate, args.seconds, logdir)
        runs.append(r)
        print(r, flush=True)
    reset()
    out = write_result(
        "b2",
        {
            "benchmark": "B2",
            "shards": SHARDS,
            "replay": args.replay.name,
            "machine": machine(),
            "runs": runs,
            "note": (
                "Latency = commit time - ingest stamp, for every persisted fix (10 s sampling), "
                "so the reorder buffer's wait for the watermark is included. Quantiles are "
                "interpolated inside x1.6 histogram buckets. At this offered rate event time "
                "runs faster than wall time, so ALLOWED_LATENESS (event time) costs "
                "lateness / speedup of wall time."
            ),
        },
    )
    print(f"wrote {out}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
