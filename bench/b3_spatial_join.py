"""B3: spatial join, ms per tick (DESIGN §9), best of N runs (timeit: noise only adds time).

Synthetic clustered vessels in the Danish straits. For each n, the same snapshot goes
through the naive O(n²) join and the H3 bucket join; the pair sets must be identical
(otherwise the timing means nothing), and both are timed.

The PostGIS ``ST_DWithin`` variant (with/without GiST) is not here yet: it is first in the
DESIGN §11 cut order and needs the compose database, so it is added with B1-B4 in 4.2.

    uv run python bench/b3_spatial_join.py [--sizes 1000 5000 ...] [--naive-max 20000]
"""

import argparse
import json
import math
import platform
import random
import sys
import time
from collections.abc import Callable
from pathlib import Path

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


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--sizes", type=int, nargs="+", default=[1_000, 5_000, 20_000, 50_000])
    ap.add_argument("--naive-max", type=int, default=20_000, help="skip naive above this n")
    ap.add_argument("--repeats", type=int, default=5)
    ap.add_argument("--seed", type=int, default=42)
    args = ap.parse_args()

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
