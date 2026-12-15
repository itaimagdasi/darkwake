"""Shared plumbing for the B1/B2/B4 benchmarks (DESIGN §9).

The benchmarks run the real services (``darkwake track`` / ``rendezvous`` as processes) against
the compose Postgres and Redis, in their own database (``darkwake_bench``) and Redis db 14, so
they never touch dev data (``darkwake``, Redis db 0) or the integration tests (db 15).

Workers expose Prometheus metrics on a private port each; the numbers in the result files are
read from there (the same metrics a Grafana dashboard shows), plus Redis' own view of the
consumer groups.
"""

import asyncio
import itertools
import json
import os
import platform
import subprocess
import sys
import time
import urllib.request
from collections.abc import Iterator, Sequence
from dataclasses import dataclass, field
from pathlib import Path
from typing import IO, Any

import redis
from prometheus_client.parser import text_string_to_metric_families
from sqlalchemy import make_url, text
from sqlalchemy.ext.asyncio import create_async_engine

from darkwake.config import Settings
from darkwake.ingest.replay_clock import ReplayClock
from darkwake.ingest.runner import IngestStats, run_ingest
from darkwake.ingest.watermarks import WatermarkEmitter
from darkwake.stream.consumer import GROUP
from darkwake.stream.producer import ShardedProducer
from darkwake.stream.sharding import raw_stream
from darkwake.stream.slow import SLOW_GROUP, SLOW_STREAM

ROOT = Path(__file__).resolve().parents[1]
RESULTS = Path(__file__).parent / "results"
BENCH_DATABASE = "darkwake_bench"
BENCH_REDIS_DB = 14
SHARDS = 8
METRICS_BASE_PORT = 9101

type Sample = dict[tuple[str, tuple[tuple[str, str], ...]], float]


def machine() -> str:
    return f"{platform.system()} {platform.machine()} {platform.processor()}"


def bench_urls() -> tuple[str, str]:
    """(database url, redis url) of the benchmark sandbox, derived from the dev settings."""
    base = Settings()
    db = make_url(str(base.database_url)).set(database=BENCH_DATABASE)
    rd = make_url(str(base.redis_url)).set(database=str(BENCH_REDIS_DB))
    return db.render_as_string(hide_password=False), rd.render_as_string(hide_password=False)


def redis_client() -> redis.Redis:
    return redis.Redis.from_url(bench_urls()[1])


async def _prepare_database(admin_url: str, url: str) -> None:
    admin = create_async_engine(admin_url, isolation_level="AUTOCOMMIT")
    try:
        async with admin.connect() as conn:
            exists = await conn.scalar(
                text("SELECT 1 FROM pg_database WHERE datname = :n"), {"n": BENCH_DATABASE}
            )
            if not exists:
                await conn.execute(text(f'CREATE DATABASE "{BENCH_DATABASE}"'))
    finally:
        await admin.dispose()


def ensure_database() -> None:
    """Create ``darkwake_bench`` once and bring it to the migration head."""
    url, _ = bench_urls()
    admin_url = make_url(url).set(database="postgres").render_as_string(hide_password=False)
    asyncio.run(_prepare_database(admin_url, url))
    subprocess.run(
        [sys.executable, "-m", "alembic", "upgrade", "head"],
        cwd=ROOT,
        env=os.environ | {"DARKWAKE_DATABASE_URL": url},
        check=True,
        capture_output=True,
    )


async def _truncate(url: str) -> None:
    engine = create_async_engine(url)
    try:
        async with engine.begin() as conn:
            await conn.execute(text("TRUNCATE positions, anomaly_events"))
    finally:
        await engine.dispose()


def reset() -> None:
    """Empty Redis db 14 and the benchmark tables: every run starts from nothing."""
    redis_client().flushdb()
    asyncio.run(_truncate(bench_urls()[0]))


async def _query(sql: str) -> list[tuple[Any, ...]]:
    engine = create_async_engine(bench_urls()[0])
    try:
        async with engine.connect() as conn:
            return [tuple(r) for r in (await conn.execute(text(sql))).all()]
    finally:
        await engine.dispose()


def query(sql: str) -> list[tuple[Any, ...]]:
    return asyncio.run(_query(sql))


def head_lines(path: Path, rows: int) -> Iterator[str]:
    """The header plus the first ``rows`` data lines of a CSV (``rows`` <= 0: everything)."""
    with path.open(encoding="utf-8", newline="") as fh:
        yield from fh if rows <= 0 else itertools.islice(fh, rows + 1)


def preload(path: Path, rows: int, batch: int = 500) -> IngestStats:
    """Replay the first ``rows`` rows into the shard streams at full speed (no pacing)."""
    client = redis_client()
    producer = ShardedProducer(client, SHARDS, batch)
    return run_ingest(
        head_lines(path, rows),
        producer,
        ReplayClock(None),
        watermarks=WatermarkEmitter(Settings().watermark_interval_ms),
    )


# ---------------------------------------------------------------- consumer-group state


@dataclass
class GroupState:
    lag: int = 0
    pending: int = 0
    entries_read: int = 0
    per_shard_lag: dict[int, int] = field(default_factory=dict)


def _group_info(client: redis.Redis, stream: str, group: str) -> dict[str, Any] | None:
    try:
        groups = client.xinfo_groups(stream)
    except redis.ResponseError:  # the stream does not exist yet
        return None
    for g in groups:
        if g["name"] in (group, group.encode()):
            return dict(g)
    return None


def raw_state(client: redis.Redis) -> GroupState:
    state = GroupState()
    for k in range(SHARDS):
        info = _group_info(client, raw_stream(k), GROUP)
        if info is None:
            # Not created yet: every entry is still waiting.
            lag = client.xlen(raw_stream(k))
        else:
            # `lag` is None when Redis cannot tell (after a trim/delete): treat as unknown-large.
            lag = int(info["lag"]) if info["lag"] is not None else 1
            state.pending += int(info["pending"])
            state.entries_read += int(info["entries-read"] or 0)
        state.per_shard_lag[k] = lag
        state.lag += lag
    return state


def slow_state(client: redis.Redis) -> GroupState:
    info = _group_info(client, SLOW_STREAM, SLOW_GROUP)
    if info is None:
        return GroupState(lag=client.xlen(SLOW_STREAM))
    lag = int(info["lag"]) if info["lag"] is not None else 1
    return GroupState(lag=lag, pending=int(info["pending"]))


def wait_until(predicate: Any, timeout_s: float, what: str, every_s: float = 0.25) -> float:
    """Poll ``predicate()`` until true; returns the monotonic time it became true."""
    deadline = time.monotonic() + timeout_s
    while True:
        if predicate():
            return time.monotonic()
        if time.monotonic() > deadline:
            raise TimeoutError(f"timed out after {timeout_s:.0f}s waiting for {what}")
        time.sleep(every_s)


def wait_drained(client: redis.Redis, timeout_s: float, with_slow: bool = False) -> float:
    def done() -> bool:
        s = raw_state(client)
        if s.lag or s.pending:
            return False
        if with_slow:
            r = slow_state(client)
            return not (r.lag or r.pending)
        return True

    return wait_until(done, timeout_s, "the streams to drain")


# ---------------------------------------------------------------- worker processes


@dataclass
class Worker:
    """One ``darkwake`` service process with its own metrics port."""

    name: str
    command: str
    port: int
    proc: subprocess.Popen[bytes]
    log: IO[bytes]
    started: float

    def alive(self) -> bool:
        return self.proc.poll() is None

    def kill(self) -> float:
        """SIGKILL / TerminateProcess: no cleanup, no lease release. Returns the kill time."""
        t = time.monotonic()
        self.proc.kill()
        self.proc.wait()
        return t

    def stop(self) -> None:
        if self.alive():
            self.proc.kill()
            self.proc.wait()
        self.log.close()

    def scrape(self) -> Sample:
        return scrape(self.port)


def start_worker(
    command: str, name: str, port: int, logdir: Path, extra_env: dict[str, str] | None = None
) -> Worker:
    db_url, redis_url = bench_urls()
    env = os.environ | {
        "DARKWAKE_DATABASE_URL": db_url,
        "DARKWAKE_REDIS_URL": redis_url,
        "DARKWAKE_METRICS_PORT": str(port),
        "DARKWAKE_LOG_LEVEL": "WARNING",
        "DARKWAKE_LOG_FORMAT": "json",
        "DARKWAKE_TRACKER_ID": name,
        "PYTHONUNBUFFERED": "1",
    }
    if extra_env:
        env |= extra_env
    logdir.mkdir(parents=True, exist_ok=True)
    log = (logdir / f"{name}.log").open("wb")
    proc = subprocess.Popen(
        [sys.executable, "-m", "darkwake.cli", command],
        cwd=ROOT,
        env=env,
        stdout=log,
        stderr=subprocess.STDOUT,
    )
    return Worker(name, command, port, proc, log, time.monotonic())


def scrape(port: int) -> Sample:
    """All samples of one /metrics endpoint: ``{(name, sorted labels): value}``."""
    with urllib.request.urlopen(f"http://127.0.0.1:{port}/metrics", timeout=2) as resp:
        body = resp.read().decode()
    out: Sample = {}
    for family in text_string_to_metric_families(body):
        for s in family.samples:
            out[(s.name, tuple(sorted(s.labels.items())))] = s.value
    return out


def wait_metrics_up(workers: Sequence[Worker], timeout_s: float = 60.0) -> None:
    def up() -> bool:
        for w in workers:
            if not w.alive():
                raise RuntimeError(f"{w.name} exited early; see its log")
            try:
                w.scrape()
            except OSError:
                return False
        return True

    wait_until(up, timeout_s, "worker metrics endpoints", every_s=0.2)


def total(samples: Sequence[Sample], name: str) -> float:
    return sum(v for s in samples for (n, _), v in s.items() if n == name)


def histogram_quantiles(
    samples: Sequence[Sample], name: str, qs: Sequence[float]
) -> dict[str, float | None]:
    """Quantiles of a Prometheus histogram summed over workers (``histogram_quantile``).

    Linear interpolation inside the bucket that holds the rank, exactly as Prometheus does, so
    the precision is the bucket width (x1.6 steps here). Returns seconds.
    """
    buckets: dict[float, float] = {}
    for s in samples:
        for (n, labels), v in s.items():
            if n == f"{name}_bucket":
                le = float(dict(labels)["le"])
                buckets[le] = buckets.get(le, 0.0) + v
    bounds = sorted(buckets)
    count = buckets[bounds[-1]] if bounds else 0.0
    out: dict[str, float | None] = {}
    for q in qs:
        label = f"p{round(q * 100):d}"
        if count <= 0:
            out[label] = None
            continue
        rank = q * count
        prev_bound, prev_count = 0.0, 0.0
        value: float | None = None
        for b in bounds:
            if buckets[b] >= rank:
                if b == float("inf"):
                    value = prev_bound
                else:
                    span = buckets[b] - prev_count
                    frac = (rank - prev_count) / span if span else 1.0
                    value = prev_bound + (b - prev_bound) * frac
                break
            prev_bound, prev_count = b, buckets[b]
        out[label] = value
    return out


def write_result(name: str, doc: dict[str, Any]) -> Path:
    RESULTS.mkdir(parents=True, exist_ok=True)
    out = RESULTS / f"{name}.json"
    out.write_text(json.dumps(doc, indent=2) + "\n", encoding="utf-8")
    return out


def stop_all(workers: Sequence[Worker]) -> None:
    for w in workers:
        w.stop()
