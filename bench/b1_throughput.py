"""B1: throughput vs parallelism (DESIGN §9), plus ORM vs Core inserts.

For each N in --workers: empty the sandbox, replay the first --rows rows of the 6 h replay into
the K = 8 shard streams at full speed (no workers running: that is the ingest rate), start N
``darkwake track`` processes, and time until every shard is drained. The clock starts when all
N metrics endpoints answer, with whatever the first worker already did subtracted, so Python's
import time is out of the number but the lease rebalance is in it. Worker CPU time comes from
each worker's own ``darkwake_process_cpu_seconds`` gauge.

    uv run python bench/b1_throughput.py --replay data/replay/kattegat-2026-12-10T06-12.csv
"""

import argparse
import asyncio
import os
import tempfile
import time
from pathlib import Path
from typing import Any

from common import (
    METRICS_BASE_PORT,
    SHARDS,
    Worker,
    bench_urls,
    ensure_database,
    machine,
    preload,
    raw_state,
    redis_client,
    reset,
    start_worker,
    stop_all,
    total,
    wait_drained,
    wait_metrics_up,
    write_result,
)
from sqlalchemy import Float, Integer, MetaData, cast, func
from sqlalchemy.dialects.postgresql import ENUM, TIMESTAMP
from sqlalchemy.ext.asyncio import AsyncEngine, async_sessionmaker, create_async_engine
from sqlalchemy.orm import DeclarativeBase, Mapped, mapped_column
from sqlalchemy.types import UserDefinedType

from darkwake.db.positions import insert_positions, ms_to_datetime
from darkwake.domain.models import NavStatus, PositionKind, PositionReport, ShipCategory, StoredFix


def run_one(n: int, replay: Path, rows: int, logdir: Path) -> dict[str, Any]:
    reset()
    ing = preload(replay, rows)
    client = redis_client()
    entries_in_streams = raw_state(client).lag
    workers: list[Worker] = []
    try:
        workers = [
            start_worker("track", f"b1-{n}-{i}", METRICS_BASE_PORT + i, logdir) for i in range(n)
        ]
        wait_metrics_up(workers)
        before = [w.scrape() for w in workers]
        t0 = time.monotonic()
        t1 = wait_drained(client, timeout_s=3600)
        after = [w.scrape() for w in workers]
    finally:
        stop_all(workers)
    entries = [
        total([a], "darkwake_entries_processed_total")
        - total([b], "darkwake_entries_processed_total")
        for a, b in zip(after, before, strict=True)
    ]
    cpu = [
        total([a], "darkwake_process_cpu_seconds") - total([b], "darkwake_process_cpu_seconds")
        for a, b in zip(after, before, strict=True)
    ]
    wall = t1 - t0
    done = sum(entries)
    return {
        "workers": n,
        "ingest_rows": ing.accepted,
        "ingest_rows_per_s": round(ing.rows_per_s),
        "stream_entries": entries_in_streams,
        # What was left to do when the clock started is `entries_in_streams - already processed`;
        # `processed` counts only entries applied after t0, so the rate below is conservative.
        "processed": int(done),
        "wall_s": round(wall, 2),
        "msgs_per_s": round(done / wall) if wall else None,
        "per_worker_entries": [int(e) for e in entries],
        "cpu_s_per_worker": [round(c, 1) for c in cpu],
        "cpu_s_per_1k_entries": round(sum(cpu) / done * 1000, 3) if done else None,
        "rows_sent": int(total(after, "darkwake_position_rows_sent_total")),
        "checkpoint_mb": round(total(after, "darkwake_checkpoint_bytes_total") / 1e6, 1),
    }


# ---------------------------------------------------------------- ORM vs Core


class Geography(UserDefinedType[Any]):
    """PostGIS ``geography``, just enough to cast to it (no GeoAlchemy2 dependency)."""

    cache_ok = True

    def get_col_spec(self, **kw: Any) -> str:
        return "geography"


class Base(DeclarativeBase):
    metadata = MetaData()


class PositionRow(Base):
    """ORM mapping of ``positions``. ``geom`` is assigned a SQL expression (no GeoAlchemy2)."""

    __tablename__ = "positions"
    mmsi: Mapped[int] = mapped_column(Integer, primary_key=True)
    ts: Mapped[Any] = mapped_column(TIMESTAMP(timezone=True), primary_key=True)
    geom: Mapped[Any] = mapped_column(Geography())
    sog_kn: Mapped[float] = mapped_column(Float)
    cog_deg: Mapped[float] = mapped_column(Float)
    heading_deg: Mapped[int] = mapped_column(Integer)
    nav_status: Mapped[int] = mapped_column(Integer)
    kind: Mapped[str] = mapped_column(
        ENUM("SAMPLED", "ANCHOR", "LATE", "GLITCH", name="position_kind", create_type=False)
    )


def fake_fixes(mmsi_base: int, n: int) -> list[StoredFix]:
    return [
        StoredFix(
            PositionReport(
                mmsi=mmsi_base + i % 500,
                ts_ms=1_700_000_000_000 + i * 10_000,
                lat=55.0 + (i % 1000) * 1e-4,
                lon=11.0 + (i % 777) * 1e-4,
                sog_kn=8.5,
                cog_deg=90.0,
                heading_deg=90,
                nav_status=NavStatus(0),
                ship_category=ShipCategory.CARGO,
                source="bench",
            ),
            PositionKind.SAMPLED,
        )
        for i in range(n)
    ]


async def _insert_compare(engine: AsyncEngine, rows: int, batch: int) -> dict[str, Any]:
    out: dict[str, Any] = {}
    sessions = async_sessionmaker(engine, expire_on_commit=False)
    for label, base in (("core_text_executemany", 400_000_000), ("orm_add_all", 500_000_000)):
        fixes = fake_fixes(base, rows)
        t0 = time.perf_counter()
        for i in range(0, rows, batch):
            chunk = fixes[i : i + batch]
            if label == "core_text_executemany":
                async with engine.begin() as conn:
                    await insert_positions(conn, chunk)
            else:
                async with sessions() as session, session.begin():
                    session.add_all(
                        PositionRow(
                            mmsi=f.report.mmsi,
                            ts=ms_to_datetime(f.report.ts_ms),
                            geom=cast(
                                func.ST_SetSRID(
                                    func.ST_MakePoint(f.report.lon, f.report.lat), 4326
                                ),
                                Geography(),
                            ),
                            sog_kn=f.report.sog_kn,
                            cog_deg=f.report.cog_deg,
                            heading_deg=f.report.heading_deg,
                            nav_status=int(f.report.nav_status),
                            kind=f.kind.value,
                        )
                        for f in chunk
                    )
        elapsed = time.perf_counter() - t0
        out[label] = {"rows_per_s": round(rows / elapsed), "seconds": round(elapsed, 2)}
    return out


def insert_compare(rows: int, batch: int) -> dict[str, Any]:
    """Same rows, same batches, same database: the production insert vs the ORM unit of work."""

    async def go() -> dict[str, Any]:
        engine = create_async_engine(bench_urls()[0])
        try:
            return await _insert_compare(engine, rows, batch)
        finally:
            await engine.dispose()

    reset()
    result = asyncio.run(go())
    result["rows"], result["batch"] = rows, batch
    return result


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--replay", type=Path, required=True)
    ap.add_argument("--rows", type=int, default=600_000, help="first N CSV rows (0 = all)")
    ap.add_argument("--workers", type=int, nargs="+", default=[1, 2, 4])
    ap.add_argument("--insert-rows", type=int, default=20_000)
    ap.add_argument("--insert-batch", type=int, default=500)
    args = ap.parse_args()

    ensure_database()
    logdir = Path(tempfile.mkdtemp(prefix="b1-"))
    runs = []
    for n in args.workers:
        r = run_one(n, args.replay, args.rows, logdir)
        runs.append(r)
        print(r, flush=True)
    inserts = insert_compare(args.insert_rows, args.insert_batch)
    print(inserts, flush=True)
    reset()
    out = write_result(
        "b1",
        {
            "benchmark": "B1",
            "shards": SHARDS,
            "replay": args.replay.name,
            "rows": args.rows,
            "machine": machine(),
            "cpus": os.cpu_count(),
            "runs": runs,
            "insert_paths": inserts,
            "note": (
                "Workers are processes on one laptop that also runs Postgres and Redis, so "
                "N > cores/2 competes with them for CPU. The clock starts when every worker's "
                "metrics endpoint answers; the lease rebalance is inside the measured time."
            ),
        },
    )
    print(f"wrote {out}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
