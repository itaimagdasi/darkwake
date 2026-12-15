"""``darkwake eval ...``: inject, run, score, and the B5 report (DESIGN §8, §9)."""

import argparse
import json
from pathlib import Path
from typing import Any

from darkwake.config import get_settings
from darkwake.detectors.gap import BBox
from darkwake.eval.bench_tables import render_all, splice
from darkwake.eval.inject import Disorder
from darkwake.eval.plan import InjectConfig
from darkwake.eval.report import (
    DEFAULT_BBOX,
    eval_settings,
    make_plan,
    render_table,
    run_b5,
    run_file,
    write_injected,
)
from darkwake.eval.run import result_from_json, result_to_json
from darkwake.eval.score import score_all
from darkwake.eval.truth import GroundTruth

ABLATE: dict[str, dict[str, Any]] = {
    "spoof-confirmation": {"spoof_confirmation": False},
    "rdv-hysteresis": {"rdv_hysteresis": False},
}


def add_parser(sub: Any) -> None:
    ev = sub.add_parser("eval", help="inject known anomalies, run the engine, score it (§8)")
    cmds = ev.add_subparsers(dest="eval_command", required=True)

    inj = cmds.add_parser("inject", help="write an injected replay and its ground_truth.json")
    inj.add_argument("path", type=Path, help="the clean replay (.zip, .csv.gz or .csv)")
    inj.add_argument("--seed", type=int, default=42)
    inj.add_argument("--out", type=Path, required=True, help="injected replay (.csv)")
    inj.add_argument("--truth", type=Path, required=True, help="ground_truth.json")
    inj.add_argument("--disorder", action="store_true", help="also shuffle 5%% and duplicate 3%%")

    run = cmds.add_parser("run", help="run the engine in-process over a replay; write events")
    run.add_argument("path", type=Path)
    run.add_argument("--out", type=Path, required=True, help="events.json")
    run.add_argument("--ablate", choices=sorted(ABLATE), help="switch one mechanism off")

    sc = cmds.add_parser("score", help="score events.json against ground_truth.json")
    sc.add_argument("--truth", type=Path, required=True)
    sc.add_argument("--events", type=Path, required=True)

    b5 = cmds.add_parser("b5", help="the whole evaluation: baseline, injected, disorder, ablations")
    b5.add_argument("path", type=Path, help="the clean replay")
    b5.add_argument("--seed", type=int, default=42)
    b5.add_argument("--work", type=Path, default=Path("data/eval"), help="where files go")
    b5.add_argument("--out", type=Path, default=Path("bench/results/b5.json"))

    tab = cmds.add_parser("table", help="render the B5 table from its JSON")
    tab.add_argument("path", type=Path, nargs="?", default=Path("bench/results/b5.json"))

    rd = cmds.add_parser("readme", help="render B1-B5 into the README from bench/results")
    rd.add_argument("--readme", type=Path, default=Path("README.md"))
    rd.add_argument("--results", type=Path, default=Path("bench/results"))
    rd.add_argument("--check", action="store_true", help="exit 1 if the README is out of date")


def _inject_config() -> InjectConfig:
    return InjectConfig(bbox=BBox(*DEFAULT_BBOX))


def main(args: argparse.Namespace) -> int:
    match args.eval_command:
        case "inject":
            plan, meta = make_plan(args.path, _inject_config(), args.seed)
            rows = write_injected(
                args.path, plan, args.out, Disorder(seed=args.seed) if args.disorder else None
            )
            args.truth.parent.mkdir(parents=True, exist_ok=True)
            truth = plan.truth(meta)
            args.truth.write_text(json.dumps(truth.to_json(), indent=1), "utf-8")
            print(
                f"wrote {rows:,} rows to {args.out}; planted {plan.placed} (asked {plan.requested})"
            )
        case "run":
            settings = eval_settings(get_settings())
            if args.ablate:
                settings = settings.model_copy(update=ABLATE[args.ablate])
            result = run_file(args.path, settings)
            args.out.parent.mkdir(parents=True, exist_ok=True)
            args.out.write_text(json.dumps(result_to_json(result)), "utf-8")
            print(
                f"{result.positions:,} positions in {result.elapsed_s:.1f}s "
                f"({result.positions_per_s:,.0f}/s); events {result.count_by_type()}"
            )
        case "score":
            truth = GroundTruth.from_json(json.loads(args.truth.read_text("utf-8")))
            result = result_from_json(json.loads(args.events.read_text("utf-8")))
            scores = score_all(truth, result.events, result.emitted_at_ms)
            print(json.dumps({t.value: s.to_json() for t, s in scores.items()}, indent=1))
        case "b5":
            doc = run_b5(args.path, args.work, args.seed, get_settings(), _inject_config())
            args.out.parent.mkdir(parents=True, exist_ok=True)
            args.out.write_text(json.dumps(doc, indent=1) + "\n", "utf-8")
            print(render_table(doc))
        case "table":
            print(render_table(json.loads(args.path.read_text("utf-8"))))
        case "readme":
            current = args.readme.read_text("utf-8")
            updated = splice(current, render_all(args.results))
            if args.check:
                if updated != current:
                    print(f"{args.readme} is out of date: run `darkwake eval readme`")
                    return 1
                print(f"{args.readme} is up to date")
            else:
                args.readme.write_text(updated, "utf-8", newline="\n")
                print(f"updated {args.readme}")
    return 0
