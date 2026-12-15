"""B3: spatial join, ms per tick (DESIGN §9), best of N runs (timeit: noise only adds time).

Synthetic clustered vessels in the Danish straits. For each n, the same snapshot goes
through the naive O(n²) join and the H3 bucket join; the pair sets must be identical
(otherwise the timing means nothing), and both are timed.

``--postgis`` adds the database arm (DESIGN §9): the same snapshot loaded into a ``geography``
column of the benchmark database (needs the compose Postgres), self-joined with
``ST_DWithin(a.g, b.g, 500)``, with a GiST index and without one. Load and index build are not
timed; the pair count is checked against the H3 join (PostGIS measures on the spheroid, so a
pair within centimetres of 500 m may fall either side: the difference is reported, not hidden).

    uv run python bench/b3_spatial_join.py [--sizes 1000 5000 ...] [--naive-max 20000] [--postgis]
"""

import argparse
import asyncio
import json
import math
import platform
import random
import sys
import time
from collections.abc import Callable
from pathlib import Path

from common import bench_urls, ensure_database
from sqlalchemy import text
from sqlalchemy.ext.asyncio import create_async_engine

from darkwake.detectors.spatial_index import (
    RENDEZVOUS_D_KM,
    RENDEZVOUS_RES,
    Pair,
    Point,
    h3_pairs,
    naive_pairs,
)

BBOX = (54.5, 57.8, 8.0, 13.0)  # lat_min, lat_max, lon_min, lon_max (D8: Danish straits)
KM_PER_DEG_LAT = 111.195
NOTE = (
    "Best of N runs (timeit: noise only adds time); naive is a single run from 5,000 "
    "vessels up. PostGIS joins a geography column on the spheroid (a few dozen pairs "
    "near 500 m differ from the sphere-based H3 count); no-index arm only to 5,000. "
    "PostGIS runs on the same laptop as the benchmark, and the laptop throttles under "
    "sustained load, so only the order of magnitude between arms is meaningful."
)
OUT = Path(__file__).parent / "results" / "b3.json"


def snapshot(n: int, seed: int) -> list[Point]:
    """40 % of vessels in tight groups (radius 0.4 km, ~12 each), the rest uniform."""
    rng = random.Random(seed)
    lat_min, lat_max, lon_min, lon_max = BBOX
    points: list[Point] = []
    while len(points) < n:
        lat, lon = rng.uniform(lat_min, lat_max), rng.uniform(lon_min, lon_max)
        group = rng.randint(8, 16) if rng.random() < 0.4 else 1
        for _ in range(min(group, n - len(points))):
            r, a = rng.uniform(0, 0.4 if group > 1 else 0.0), rng.uniform(0, 2 * math.pi)
            points.append(
                Point(
                    len(points),
                    lat + r * math.cos(a) / KM_PER_DEG_LAT,
                    lon + r * math.sin(a) / (KM_PER_DEG_LAT * math.cos(math.radians(lat))),
                )
            )
    return points


def time_ms(
    fn: Callable[[list[Point]], list[Pair]], points: list[Point], repeats: int
) -> tuple[float, list[Pair]]:
    samples: list[float] = []
    result: list[Pair] = []
    for _ in range(repeats):
        result = []  # free the previous result first: a live 250k-pair list slows the next run's GC
        t0 = time.perf_counter()
        result = fn(points)
        samples.append((time.perf_counter() - t0) * 1000)
    return min(samples), result


PAIRS_SQL = text(
    "SELECT count(*) FROM b3_points a JOIN b3_points b "
    "ON a.id < b.id AND ST_DWithin(a.g, b.g, :d_m)"
)


async def _postgis_arm(
    points: list[Point], repeats: int, nogist_max: int
) -> dict[str, float | int | None]:
    engine = create_async_engine(bench_urls()[0])
    out: dict[str, float | int | None] = {"gist_ms": None, "nogist_ms": None, "pairs": None}
    try:
        async with engine.begin() as conn:
            await conn.execute(text("DROP TABLE IF EXISTS b3_points"))
            await conn.execute(text("CREATE TABLE b3_points (id int PRIMARY KEY, g geography)"))
            await conn.execute(
                text(
                    "INSERT INTO b3_points VALUES "
                    "(:id, ST_SetSRID(ST_MakePoint(:lon, :lat), 4326)::geography)"
                ),
                [{"id": p.mmsi, "lat": p.lat, "lon": p.lon} for p in points],
            )

        async def best(runs: int) -> tuple[float, int]:
            samples: list[float] = []
            count = 0
            for _ in range(runs):
                async with engine.connect() as conn:
                    t0 = time.perf_counter()
                    count = int(await conn.scalar(PAIRS_SQL, {"d_m": RENDEZVOUS_D_KM * 1000}) or 0)
                    samples.append((time.perf_counter() - t0) * 1000)
            return min(samples), count

        async with engine.begin() as conn:
            await conn.execute(text("CREATE INDEX b3_points_g ON b3_points USING GIST (g)"))
            await conn.execute(text("ANALYZE b3_points"))
        gist_ms, pairs = await best(repeats)
        out["gist_ms"], out["pairs"] = round(gist_ms, 2), pairs
        if len(points) <= nogist_max:
            async with engine.begin() as conn:
                await conn.execute(text("DROP INDEX b3_points_g"))
                await conn.execute(text("ANALYZE b3_points"))
            nogist_ms, nogist_pairs = await best(1)
            assert nogist_pairs == pairs, (nogist_pairs, pairs)
            out["nogist_ms"] = round(nogist_ms, 2)
    finally:
        async with engine.begin() as conn:
            await conn.execute(text("DROP TABLE IF EXISTS b3_points"))
        await engine.dispose()
    return out


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--sizes", type=int, nargs="+", default=[1_000, 5_000, 20_000, 50_000])
    ap.add_argument("--naive-max", type=int, default=20_000, help="skip naive above this n")
    ap.add_argument("--repeats", type=int, default=5)
    ap.add_argument(
        "--postgis", action="store_true", help="add the ST_DWithin arm (needs Postgres)"
    )
    ap.add_argument("--postgis-max", type=int, default=20_000, help="skip PostGIS above this n")
    ap.add_argument("--nogist-max", type=int, default=5_000, help="no-index arm only up to this n")
    ap.add_argument("--seed", type=int, default=42)
    args = ap.parse_args()

    if args.postgis:
        ensure_database()
    rows = []
    for n in args.sizes:
        pts = snapshot(n, args.seed)
        h3_ms, h3_result = time_ms(h3_pairs, pts, args.repeats)
        row: dict[str, object] = {"n": n, "pairs": len(h3_result), "h3_ms": round(h3_ms, 2)}
        if n <= args.naive_max:
            # naive is slow: fewer repeats once it takes seconds
            naive_ms, naive_result = time_ms(naive_pairs, pts, 1 if n >= 5_000 else args.repeats)
            if naive_result != h3_result:
                print(f"MISMATCH at n={n}", file=sys.stderr)
                return 1
            row["naive_ms"] = round(naive_ms, 2)
            row["speedup"] = round(naive_ms / h3_ms, 1)
        else:
            row["naive_ms"] = None
        if args.postgis and n <= args.postgis_max:
            pg = asyncio.run(_postgis_arm(pts, min(args.repeats, 3), args.nogist_max))
            row["postgis_gist_ms"] = pg["gist_ms"]
            row["postgis_nogist_ms"] = pg["nogist_ms"]
            row["postgis_pairs"] = pg["pairs"]
        rows.append(row)
        print(row, flush=True)

    OUT.parent.mkdir(parents=True, exist_ok=True)
    OUT.write_text(
        json.dumps(
            {
                "benchmark": "B3",
                "d_km": RENDEZVOUS_D_KM,
                "h3_res": RENDEZVOUS_RES,
                "seed": args.seed,
                "python": platform.python_version(),
                "machine": f"{platform.system()} {platform.machine()} {platform.processor()}",
                "rows": rows,
                "note": NOTE,
            },
            indent=2,
        )
        + "\n",
        encoding="utf-8",
    )
    print(f"wrote {OUT}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
