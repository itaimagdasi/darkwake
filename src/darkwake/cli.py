"""``darkwake`` command line: one entrypoint per service (DESIGN §1)."""

import argparse
import asyncio
import os
import socket
import sys
import time
from collections.abc import Sequence
from pathlib import Path

import redis
import redis.asyncio as aioredis

from darkwake.config import get_settings
from darkwake.db.engine import make_engine
from darkwake.eval import cli as eval_cli
from darkwake.ingest.files import open_csv
from darkwake.ingest.replay_clock import ReplayClock
from darkwake.ingest.runner import run_ingest
from darkwake.ingest.watermarks import WatermarkEmitter
from darkwake.observability import metrics
from darkwake.observability.logging import configure_logging
from darkwake.services.rendezvous import rendezvous_config, run_rendezvous
from darkwake.services.tracker import processor_config, run_tracker
from darkwake.stream.consumer import ShardConsumer
from darkwake.stream.events import EventPublisher
from darkwake.stream.lease import LeaseStore
from darkwake.stream.producer import ShardedProducer
from darkwake.stream.sharding import raw_stream
from darkwake.stream.slow import SLOW_GROUP, SLOW_STREAM, SlowPublisher


def parse_speed(text: str) -> float | None:
    if text == "max":
        return None
    speed = float(text)
    if speed <= 0:
        raise argparse.ArgumentTypeError("speed must be > 0 or 'max'")
    return speed


def start_metrics(port: int) -> None:
    """Serve this worker's /metrics (0 = off). The ingestor is one-shot: nothing to scrape."""
    if port:
        metrics.serve_metrics(port)


def ingest(path: Path, speed: float | None) -> int:
    settings = get_settings()
    client = redis.Redis.from_url(str(settings.redis_url))
    producer = ShardedProducer(client, settings.shard_count, settings.ingest_batch_size)
    with open_csv(path) as lines:
        stats = run_ingest(
            lines,
            producer,
            ReplayClock(speed),
            watermarks=WatermarkEmitter(settings.watermark_interval_ms),
        )
    rejected = ", ".join(f"{r.value}={n}" for r, n in sorted(stats.rejected.items()))
    print(
        f"ingested {stats.accepted:,} of {stats.rows:,} rows in {stats.elapsed_s:.1f}s "
        f"({stats.rows_per_s:,.0f} rows/s, {producer.flushes:,} round trips) "
        f"into {settings.shard_count} shards (+{producer.watermarks_sent:,} watermark entries); "
        f"rejected: {rejected or 'none'}"
    )
    return 0


def serve_api() -> int:
    import uvicorn  # imported lazily: ingest/track never need the web stack

    settings = get_settings()
    uvicorn.run(
        "darkwake.api.app:create_app_from_env",
        factory=True,
        host=settings.api_host,
        port=settings.api_port,
        log_config=None,  # we configure logging ourselves (JSON), uvicorn must not replace it
    )
    return 0


async def track(until_idle: bool) -> int:
    settings = get_settings()
    configure_logging(settings.log_level, settings.log_format)
    start_metrics(settings.metrics_port)
    client = aioredis.Redis.from_url(str(settings.redis_url))
    engine = make_engine(str(settings.database_url))
    worker_id = settings.tracker_id or f"{socket.gethostname()}-{os.getpid()}"
    consumer = ShardConsumer(
        client,
        [raw_stream(k) for k in range(settings.shard_count)],
        consumer=worker_id,
        count=settings.tracker_read_count,
        block_ms=min(settings.tracker_block_ms, settings.lease_renew_ms),
        max_deliveries=settings.max_deliveries,
    )
    started = time.perf_counter()
    try:
        stats = await run_tracker(
            consumer,
            engine,
            processor_config(settings),
            publisher=EventPublisher(client),
            stop_when_idle=until_idle,
            leases=LeaseStore(client, worker_id, settings.lease_ttl_ms),
            renew_ms=settings.lease_renew_ms,
            slow_publisher=SlowPublisher(client),
        )
    finally:
        await engine.dispose()
        await client.aclose()
    elapsed = time.perf_counter() - started
    events = ", ".join(f"{k}={n}" for k, n in sorted(stats.events_by_type.items()))
    print(
        f"tracked {stats.entries:,} entries in {stats.batches:,} batches in {elapsed:.1f}s "
        f"({stats.entries / elapsed if elapsed else 0:,.0f} entries/s); "
        f"rows sent {stats.rows_sent:,}, dead-lettered {stats.deadlettered}, "
        f"missing {stats.missing}, skipped {stats.skipped}; "
        f"leases acquired {stats.acquired}, released {stats.released}, lost {stats.lost}, "
        f"claimed {stats.claimed}; "
        f"events: {events or 'none'}; restored {stats.restored} shards, "
        f"{stats.checkpoints:,} checkpoints ({stats.checkpoint_bytes / 1e6:,.1f} MB)"
    )
    return 0


async def rendezvous(until_idle: bool) -> int:
    settings = get_settings()
    configure_logging(settings.log_level, settings.log_format)
    start_metrics(settings.metrics_port)
    client = aioredis.Redis.from_url(str(settings.redis_url))
    engine = make_engine(str(settings.database_url))
    consumer = ShardConsumer(
        client,
        [SLOW_STREAM],
        consumer=f"rdv-{socket.gethostname()}-{os.getpid()}",
        group=SLOW_GROUP,
        count=settings.tracker_read_count,
        block_ms=settings.tracker_block_ms,
        max_deliveries=settings.max_deliveries,
    )
    started = time.perf_counter()
    try:
        stats = await run_rendezvous(
            consumer,
            engine,
            settings.shard_count,
            rendezvous_config(settings),
            publisher=EventPublisher(client),
            stop_when_idle=until_idle,
        )
    finally:
        await engine.dispose()
        await client.aclose()
    elapsed = time.perf_counter() - started
    events = ", ".join(f"{k}={n}" for k, n in sorted(stats.by_type.items()))
    print(
        f"rendezvous: {stats.entries:,} entries ({stats.samples:,} samples, "
        f"{stats.watermarks:,} watermarks) in {stats.batches:,} batches in {elapsed:.1f}s; "
        f"dead-lettered {stats.deadlettered}, skipped {stats.skipped}, "
        f"claimed {stats.claimed}; events: {events or 'none'}; "
        f"restored {stats.restored}, {stats.checkpoints:,} checkpoints "
        f"({stats.checkpoint_bytes / 1e6:,.1f} MB)"
    )
    return 0


def main(argv: Sequence[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="darkwake")
    sub = parser.add_subparsers(dest="command", required=True)
    ing = sub.add_parser("ingest", help="replay a DMA file into the shard streams")
    ing.add_argument("path", type=Path, help=".zip, .csv.gz or .csv")
    ing.add_argument(
        "--speed", type=parse_speed, default=100.0, help="replay speed multiplier, or 'max'"
    )
    trk = sub.add_parser("track", help="consume the shard streams into PostGIS")
    trk.add_argument(
        "--until-idle",
        action="store_true",
        help="treat the input as finite: when the streams are drained, flush buffers and exit",
    )
    rdv = sub.add_parser("rendezvous", help="join slow vessels' samples into rendezvous events")
    rdv.add_argument(
        "--until-idle",
        action="store_true",
        help="treat the input as finite: exit when positions.slow is drained",
    )
    sub.add_parser("api", help="serve the HTTP API")
    eval_cli.add_parser(sub)
    args = parser.parse_args(argv)
    if args.command == "eval":
        return eval_cli.main(args)
    if args.command == "api":
        return serve_api()
    if args.command == "track":
        return asyncio.run(track(args.until_idle))
    if args.command == "rendezvous":
        return asyncio.run(rendezvous(args.until_idle))
    return ingest(args.path, args.speed)


if __name__ == "__main__":
    sys.exit(main())
