"""B4: crash recovery (DESIGN §9, §5.2).

One clean run, then ``--trials`` runs in which one of two trackers is killed (SIGKILL / Windows
TerminateProcess: no cleanup, no lease release) at a random point of the backlog and started
again under a new worker id, as a container restart policy would. Each run has two trackers and
one rendezvous stage; the input is preloaded, so "a random point" is a random fraction (20-80 %)
of the entries the consumer groups have delivered.

Reported per trial: how long until every shard the victim held has a new owner (the lease TTL,
15 s, is the floor), how long until the backlog is drained, and the **event-set diff against
the clean run, which must be empty**: events, their final status, and a fingerprint of the
``positions`` table. A clean run with no events would make that diff vacuous, so it is refused.

    uv run python bench/b4_recovery.py --input data/eval/injected.csv
"""

import argparse
import hashlib
import random
import tempfile
import time
from pathlib import Path
from typing import Any

from common import (
    METRICS_BASE_PORT,
    SHARDS,
    Worker,
    ensure_database,
    histogram_quantiles,
    machine,
    preload,
    query,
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

from darkwake.stream.checkpoint import epoch_key
from darkwake.stream.lease import lease_key

EVENTS_SQL = """
SELECT event_key, type::text, status::text, mmsi, other_mmsi, start_ts, end_ts, score, details::text
FROM anomaly_events ORDER BY event_key
"""
POSITIONS_SQL = """
SELECT kind::text, count(*), md5(string_agg(mmsi || ':' || ts::text, ',' ORDER BY mmsi, ts))
FROM positions GROUP BY kind ORDER BY kind
"""


def fingerprint() -> dict[str, Any]:
    events = query(EVENTS_SQL)
    positions = query(POSITIONS_SQL)
    by_type: dict[str, int] = {}
    for row in events:
        name = f"{row[1]}/{row[2]}"
        by_type[name] = by_type.get(name, 0) + 1
    return {
        "events": [[str(c) for c in row] for row in events],
        "by_type": dict(sorted(by_type.items())),
        "positions": [[str(c) for c in row] for row in positions],
    }


def digest(fp: dict[str, Any]) -> str:
    return hashlib.sha256(repr((fp["events"], fp["positions"])).encode()).hexdigest()[:16]


def diff(clean: dict[str, Any], trial: dict[str, Any]) -> dict[str, int]:
    a, b = {tuple(r) for r in clean["events"]}, {tuple(r) for r in trial["events"]}
    p, q = {tuple(r) for r in clean["positions"]}, {tuple(r) for r in trial["positions"]}
    return {
        "events_missing": len(a - b),
        "events_extra": len(b - a),
        "position_groups_different": len(p ^ q),
    }


def start_stack(tag: str, logdir: Path) -> tuple[Worker, Worker, Worker]:
    a = start_worker("track", f"b4-{tag}-a", METRICS_BASE_PORT, logdir)
    b = start_worker("track", f"b4-{tag}-b", METRICS_BASE_PORT + 1, logdir)
    r = start_worker("rendezvous", f"b4-{tag}-rdv", METRICS_BASE_PORT + 2, logdir)
    wait_metrics_up([a, b, r])
    return a, b, r


def run_clean(path: Path, rows: int, logdir: Path) -> tuple[dict[str, Any], dict[str, Any]]:
    reset()
    preload(path, rows)
    client = redis_client()
    workers: list[Worker] = []
    try:
        a, b, r = start_stack("clean", logdir)
        workers = [a, b, r]
        started = time.monotonic()
        wait_drained(client, timeout_s=3600, with_slow=True)
        drained_s = time.monotonic() - started
        samples = [a.scrape(), b.scrape()]
    finally:
        stop_all(workers)
    checkpoints = total(samples, "darkwake_checkpoints_total")
    q = histogram_quantiles(samples, "darkwake_checkpoint_seconds", [0.5, 0.95, 0.99])
    stats = {
        "drain_s": round(drained_s, 1),
        "checkpoints": int(checkpoints),
        "checkpoint_bytes_avg": round(
            total(samples, "darkwake_checkpoint_bytes_total") / checkpoints
        )
        if checkpoints
        else None,
        "checkpoint_ms": {k: None if v is None else round(v * 1000, 1) for k, v in q.items()},
    }
    return fingerprint(), stats


def run_trial(path: Path, rows: int, seed: int, trial: int, logdir: Path) -> dict[str, Any]:
    rng = random.Random(seed * 1000 + trial)
    reset()
    ing = preload(path, rows)
    client = redis_client()
    total_entries = raw_state(client).lag
    fraction = rng.uniform(0.2, 0.8)
    victim_is_a = rng.random() < 0.5
    workers: list[Worker] = []
    try:
        a, b, r = start_stack(f"t{trial}", logdir)
        workers = [a, b, r]
        wait_until(
            lambda: total([a.scrape(), b.scrape()], "darkwake_shards_owned") == SHARDS,
            60,
            "all shards to be owned",
        )
        wait_until(
            lambda: raw_state(client).entries_read >= fraction * total_entries,
            3600,
            "the kill point",
        )
        victim = a if victim_is_a else b
        # Who owns what, read from the leases themselves (the source of truth).
        owned = [k for k in range(SHARDS) if client.get(lease_key(k)) == victim.name.encode()]
        epochs = {k: int(client.get(epoch_key(k)) or 0) for k in owned}
        state = raw_state(client)
        t_kill = victim.kill()
        workers.remove(victim)
        revived = start_worker(
            "track", victim.name + "-restarted", victim.port, logdir
        )  # same port, new id: a container restart gets a new hostname
        workers.append(revived)

        def taken_over() -> bool:
            return all(int(client.get(epoch_key(k)) or 0) > epochs[k] for k in owned)

        t_owned = wait_until(taken_over, 120, "the victim's shards to be re-acquired", 0.1)
        wait_drained(client, timeout_s=3600, with_slow=True)
        drained_s = time.monotonic() - t_kill
        result_fp = fingerprint()
    finally:
        stop_all(workers)
    return {
        "trial": trial,
        "killed": victim.name,
        "kill_fraction": round(state.entries_read / total_entries, 3),
        "shards_held_by_victim": owned,
        "pending_at_kill": state.pending,
        "stream_entries": total_entries,
        "ingest_rows": ing.accepted,
        "takeover_s": round(t_owned - t_kill, 2),
        "drained_after_kill_s": round(drained_s, 1),
        "fingerprint": digest(result_fp),
        "_fp": result_fp,
    }


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--input", type=Path, default=Path("data/eval/injected.csv"))
    ap.add_argument("--rows", type=int, default=400_000)
    ap.add_argument("--trials", type=int, default=5)
    ap.add_argument("--seed", type=int, default=42)
    args = ap.parse_args()

    ensure_database()
    logdir = Path(tempfile.mkdtemp(prefix="b4-"))
    clean_fp, clean_stats = run_clean(args.input, args.rows, logdir)
    print("clean:", clean_fp["by_type"], clean_stats, flush=True)
    if not clean_fp["events"]:
        raise SystemExit("the clean run produced no events: an empty diff would prove nothing")

    trials = []
    for t in range(args.trials):
        res = run_trial(args.input, args.rows, args.seed, t, logdir)
        fp = res.pop("_fp")
        res["diff_vs_clean"] = diff(clean_fp, fp)
        res["identical"] = (
            fp["events"] == clean_fp["events"] and fp["positions"] == clean_fp["positions"]
        )
        trials.append(res)
        print(res, flush=True)

    reset()
    out = write_result(
        "b4",
        {
            "benchmark": "B4",
            "shards": SHARDS,
            "input": args.input.name,
            "rows": args.rows,
            "machine": machine(),
            "lease_ttl_s": 15,
            "clean": {
                "events_by_type": clean_fp["by_type"],
                "events": len(clean_fp["events"]),
                "fingerprint": digest(clean_fp),
                **clean_stats,
            },
            "trials": trials,
            "all_identical": all(t["identical"] for t in trials),
            "note": (
                "Kill = process kill (SIGKILL on Linux, TerminateProcess on Windows) of one of "
                "two tracker processes, restarted under a new id; not `docker kill`. takeover_s "
                "is kill -> every shard the victim held has a newer epoch; the 15 s lease TTL "
                "is its floor. The diff compares the anomaly_events rows and a per-kind "
                "fingerprint of positions with the clean run."
            ),
        },
    )
    print(f"wrote {out}")
    return 0 if all(t["identical"] for t in trials) else 1


if __name__ == "__main__":
    raise SystemExit(main())
