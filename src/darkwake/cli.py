"""``darkwake`` command line: one entrypoint per service (DESIGN §1)."""

import argparse
import sys
from collections.abc import Sequence
from pathlib import Path

import redis

from darkwake.config import get_settings
from darkwake.ingest.files import open_csv
from darkwake.ingest.replay_clock import ReplayClock
from darkwake.ingest.runner import run_ingest
from darkwake.stream.producer import ShardedProducer


def parse_speed(text: str) -> float | None:
    if text == "max":
        return None
    speed = float(text)
    if speed <= 0:
        raise argparse.ArgumentTypeError("speed must be > 0 or 'max'")
    return speed


def ingest(path: Path, speed: float | None) -> int:
    settings = get_settings()
    client = redis.Redis.from_url(str(settings.redis_url))
    producer = ShardedProducer(client, settings.shard_count, settings.ingest_batch_size)
    with open_csv(path) as lines:
        stats = run_ingest(lines, producer, ReplayClock(speed))
    rejected = ", ".join(f"{r.value}={n}" for r, n in sorted(stats.rejected.items()))
    print(
        f"ingested {stats.accepted:,} of {stats.rows:,} rows in {stats.elapsed_s:.1f}s "
        f"({stats.rows_per_s:,.0f} rows/s, {producer.flushes:,} round trips) "
        f"into {settings.shard_count} shards; rejected: {rejected or 'none'}"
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
    args = parser.parse_args(argv)
    return ingest(args.path, args.speed)


if __name__ == "__main__":
    sys.exit(main())
