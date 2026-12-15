"""B5: detection quality (DESIGN §8, §9). Runs the whole evaluation and renders its table.

    clean replay ──► baseline run              alerts per 1,000 vessel-hours (no truth exists)
         │
         └─► plan(seed) ─► injected.csv ─► run ─► precision / recall / decoy FPR / latency
                  │             │
                  │             └─ run with each ablation (one flag each)
                  └─► injected + disorder.csv ─► run ─► event set must equal the ordered run

Everything is written to JSON first (``bench/results/b5.json``); the Markdown table is
rendered *from that file* by :func:`render_table`, so the README never holds a number that
the repository cannot reproduce.
"""

import csv
import json
import os
import platform
import random
import sys
from collections.abc import Iterator
from dataclasses import replace
from pathlib import Path
from typing import Any

from darkwake.config import Settings
from darkwake.detectors.gap import BBox
from darkwake.domain.events import AnomalyEvent, AnomalyType, JsonValue
from darkwake.eval.inject import Disorder, inject_rows
from darkwake.eval.plan import InjectConfig, Plan, build_timelines, plan_injections
from darkwake.eval.run import RunResult, messages_from_csv, run_messages
from darkwake.eval.score import DetectorScore, event_set_diff, score_all
from darkwake.eval.truth import GroundTruth
from darkwake.ingest.dma_csv import Rejected, read_dma_csv
from darkwake.ingest.files import open_csv

DEFAULT_BBOX = (9.5, 55.3, 12.8, 58.2)  # the prepared Kattegat replay (docs/data.md)
FLOORS_MS = {"DARK_GAP": 30 * 60_000, "TELEPORT": 0, "RENDEZVOUS": 60 * 60_000}
ABLATIONS: tuple[tuple[str, str, dict[str, Any]], ...] = (
    ("spoof confirmation off", "TELEPORT", {"spoof_confirmation": False}),
    ("rendezvous hysteresis off", "RENDEZVOUS", {"rdv_hysteresis": False}),
)


def eval_settings(base: Settings) -> Settings:
    """The settings an evaluation runs with: the replay's bbox, so the edge rule (§6.2) is on."""
    return base.model_copy(update={"replay_bbox": base.replay_bbox or DEFAULT_BBOX})


def run_file(path: Path, settings: Settings) -> RunResult:
    with open_csv(path) as lines:
        return run_messages(messages_from_csv(lines, settings.watermark_interval_ms), settings)


def write_rows(rows: Iterator[list[str]], path: Path) -> int:
    n = 0
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w", encoding="utf-8", newline="") as fh:
        writer = csv.writer(fh, lineterminator="\n")
        for row in rows:
            writer.writerow(row)
            n += 1
    return n - 1


def make_plan(clean: Path, cfg: InjectConfig, seed: int) -> tuple[Plan, dict[str, JsonValue]]:
    with open_csv(clean) as lines:
        reports = (r for r in read_dma_csv(lines) if not isinstance(r, Rejected))
        timelines = build_timelines(reports)
    fixes = sum(len(t) for t in timelines.values())
    meta: dict[str, JsonValue] = {
        "source": clean.name,
        "source_vessels": len(timelines),
        "source_fixes_deduped": fixes,
    }
    return plan_injections(timelines, cfg, seed), meta


def write_injected(clean: Path, plan: Plan, out: Path, disorder: Disorder | None = None) -> int:
    with open_csv(clean) as lines:
        return write_rows(inject_rows(lines, plan, disorder), out)


def _score_json(scores: dict[AnomalyType, DetectorScore]) -> dict[str, Any]:
    return {t.value: s.to_json(FLOORS_MS[t.value]) for t, s in scores.items()}


def review_sample(events: dict[str, AnomalyEvent], n: int, seed: int) -> list[dict[str, Any]]:
    """A random sample per detector for manual labelling (§8.1): plausible-real / artifact."""
    rng = random.Random(seed)
    out: list[dict[str, Any]] = []
    for t in AnomalyType:
        pool = sorted((e for e in events.values() if e.type is t), key=lambda e: e.key)
        for e in rng.sample(pool, min(n, len(pool))):
            out.append(
                {
                    "key": e.key,
                    "type": t.value,
                    "status": e.status.value,
                    "mmsi": e.mmsi,
                    "other_mmsi": e.other_mmsi,
                    "start_ts_ms": e.start_ts_ms,
                    "end_ts_ms": e.end_ts_ms,
                    "lat": e.lat,
                    "lon": e.lon,
                    "details": e.details,
                    "label": None,  # "plausible" | "artifact", by hand
                }
            )
    return out


def _run_info(result: RunResult) -> dict[str, Any]:
    return {
        "events": result.count_by_type(),
        "positions": result.positions,
        "vessels": result.vessels,
        "vessel_hours": round(result.vessel_hours, 1),
        "glitches_rejected": result.glitches,
        "late_fixes": result.late,
        "elapsed_s": round(result.elapsed_s, 1),
        "positions_per_s": round(result.positions_per_s),
    }


def run_b5(
    clean: Path,
    work_dir: Path,
    seed: int,
    base: Settings,
    cfg: InjectConfig | None = None,
    disorder: Disorder | None = None,
    review_n: int = 30,
) -> dict[str, Any]:
    settings = eval_settings(base)
    assert settings.replay_bbox is not None
    cfg = replace(cfg or InjectConfig(), bbox=BBox(*settings.replay_bbox))
    disorder = disorder or Disorder(seed=seed)
    work_dir.mkdir(parents=True, exist_ok=True)

    plan, meta = make_plan(clean, cfg, seed)
    truth: GroundTruth = plan.truth(meta)
    (work_dir / "ground_truth.json").write_text(json.dumps(truth.to_json(), indent=1), "utf-8")
    ordered, shuffled = work_dir / "injected.csv", work_dir / "injected_disorder.csv"
    write_injected(clean, plan, ordered)
    write_injected(clean, plan, shuffled, disorder)

    baseline = run_file(clean, settings)
    (work_dir / "review_baseline.json").write_text(
        json.dumps(review_sample(baseline.events, review_n, seed), indent=1), "utf-8"
    )
    full = run_file(ordered, settings)
    stressed = run_file(shuffled, settings)
    only_a, only_b, changed = event_set_diff(full.events, stressed.events)

    ablations: list[dict[str, Any]] = []
    for name, detector, update in ABLATIONS:
        r = run_file(ordered, settings.model_copy(update=update))
        ablations.append(
            {
                "name": name,
                "detector": detector,
                "flags": update,
                "scores": _score_json(score_all(truth, r.events, r.emitted_at_ms)),
                "run": _run_info(r),
            }
        )
    ablations.append(
        {
            "name": "coverage mask off",
            "detector": "DARK_GAP",
            "skipped": "no coverage mask exists yet (scripts/build_coverage.py, DESIGN 6.2): "
            "the flag has nothing to switch, so there is nothing to measure",
        }
    )

    hours = baseline.vessel_hours
    per_1000 = {t: round(n / hours * 1000, 2) for t, n in baseline.count_by_type().items()}
    return {
        "meta": {
            "seed": seed,
            "input": clean.name,
            "truth": truth.meta,
            "hardware": {
                "platform": platform.platform(),
                "cpu_count": os.cpu_count(),
                "python": sys.version.split()[0],
            },
            "settings": {
                k: getattr(settings, k)
                for k in (
                    "shard_count",
                    "allowed_lateness_ms",
                    "gap_ms",
                    "spoof_vmax_kn",
                    "spoof_confirmation",
                    "rdv_d_km",
                    "rdv_t_min_ms",
                    "rdv_hysteresis",
                    "replay_bbox",
                )
            },
            "tolerance_ms": 5 * 60_000,
            "disorder": {
                "shuffle_frac": disorder.shuffle_frac,
                "dup_frac": disorder.dup_frac,
                "jitter_s": disorder.jitter_s,
            },
        },
        "baseline": {
            "run": _run_info(baseline),
            "alerts_per_1000_vessel_hours": per_1000,
            "review_sample": f"{work_dir.name}/review_baseline.json (label by hand)",
        },
        "injected": {
            "scores": _score_json(score_all(truth, full.events, full.emitted_at_ms)),
            "run": _run_info(full),
        },
        "disorder": {
            "identical": not (only_a or only_b or changed),
            "only_in_ordered": only_a[:20],
            "only_in_disordered": only_b[:20],
            "changed": changed[:20],
            "ordered_events": len(full.events),
            "disordered_events": len(stressed.events),
            "run": _run_info(stressed),
        },
        "ablations": ablations,
    }


# ---------------------------------------------------------------------- rendering


def _pct(x: float | None) -> str:
    return "n/a" if x is None else f"{x * 100:.1f}%"


def _min(ms: int | None) -> str:
    return "n/a" if ms is None else f"{ms / 60_000:.1f}"


def _row(name: str, s: dict[str, Any]) -> str:
    return (
        f"| {name} | {s['matched_targets']}/{s['targets']} ({_pct(s['recall'])}) "
        f"| {s['true_alerts']}/{s['alerts_on_injected']} ({_pct(s['precision'])}) "
        f"| {s['decoys_flagged']}/{s['decoys']} ({_pct(s['decoy_fpr'])}) "
        f"| {_min(s['latency_p50_ms'])} / {_min(s['latency_p95_ms'])} "
        f"| {_min(s['latency_floor_ms'])} |"
    )


def render_table(doc: dict[str, Any]) -> str:
    """The B5 table, from the JSON the run wrote."""
    head = (
        "| Detector | Recall (injected) | Precision (injected vessels) | Decoys flagged "
        "| Latency p50 / p95 (min) | By-design floor (min) |\n|---|---|---|---|---|---|"
    )
    lines = ["### B5: detection quality", "", head]
    for t, s in doc["injected"]["scores"].items():
        lines.append(_row(t, s))
    lines += ["", "**Ablations** (one flag each; the affected detector's row)", "", head]
    for a in doc["ablations"]:
        if "skipped" in a:
            lines.append(f"| {a['name']} | not measured: {a['skipped']} | | | | |")
            continue
        lines.append(_row(f"{a['detector']}, {a['name']}", a["scores"][a["detector"]]))
    d = doc["disorder"]
    sh = doc["meta"]["disorder"]
    lines += [
        "",
        f"**Disorder** ({sh['shuffle_frac']:.0%} of fixes moved by up to ±{sh['jitter_s']} s, "
        f"{sh['dup_frac']:.0%} duplicated): event set "
        f"{'identical' if d['identical'] else 'DIFFERENT'} to the ordered run "
        f"({d['ordered_events']} vs {d['disordered_events']} events).",
        "",
        "**Baseline on the clean replay** (alerts per 1,000 vessel-hours; no ground truth, "
        f"{doc['baseline']['run']['vessel_hours']} vessel-hours):",
        "",
        "| Type | Alerts | per 1,000 vessel-hours |",
        "|---|---|---|",
    ]
    for t, n in doc["baseline"]["run"]["events"].items():
        lines.append(f"| {t} | {n} | {doc['baseline']['alerts_per_1000_vessel_hours'][t]} |")
    return "\n".join(lines) + "\n"
