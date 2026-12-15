"""README tables come from the result files: rendering, splicing, and freshness."""

import json
from pathlib import Path
from typing import Any

import pytest

from darkwake.eval.bench_tables import (
    END,
    START,
    render_all,
    render_b1,
    render_b2,
    render_b3,
    render_b4,
    splice,
)

ROOT = Path(__file__).resolve().parents[2]

B1: dict[str, Any] = {
    "rows": 1000,
    "shards": 8,
    "cpus": 16,
    "machine": "test box",
    "runs": [
        {
            "workers": 1,
            "msgs_per_s": 5000,
            "cpu_s_per_1k_entries": 0.1,
            "wall_s": 10.0,
            "ingest_rows_per_s": 18000,
        },
        {
            "workers": 2,
            "msgs_per_s": 9000,
            "cpu_s_per_1k_entries": 0.12,
            "wall_s": 5.5,
            "ingest_rows_per_s": 19000,
        },
    ],
    "insert_paths": {
        "rows": 20000,
        "batch": 500,
        "core_text_executemany": {"rows_per_s": 30000},
        "orm_add_all": {"rows_per_s": 1000},
    },
}


def test_b1_shows_speedup_against_one_tracker_and_the_core_orm_ratio() -> None:
    text = render_b1(B1)
    assert "| 2 | 9,000 | 1.80x |" in text
    assert "| Core / ORM | 30x |" in text
    assert "18,000 to 19,000 rows/s" in text


def test_b2_formats_latency_in_ms_and_s() -> None:
    doc = {
        "note": "n",
        "runs": [
            {
                "allowed_lateness_s": 60.0,
                "offered_per_s": 2000,
                "trackers": 2,
                "latency_ms": {"p50": 640, "p95": 3200, "p99": 4800},
                "observations": 1234,
                "max_lag_entries": 55,
                "event_speedup": 18.2,
            }
        ],
    }
    text = render_b2(doc)
    assert "| 60 s | 640 ms | 3.20 s | 4.80 s | 1,234 | 55 | 18.2x |" in text


def test_b3_adds_postgis_columns_only_when_measured() -> None:
    base: dict[str, Any] = {
        "d_km": 0.5,
        "note": "n",
        "rows": [{"n": 1000, "pairs": 10, "h3_ms": 6.0, "naive_ms": 276.0, "speedup": 46.0}],
    }
    assert "PostGIS" not in render_b3(base)
    base["rows"][0].update(postgis_gist_ms=12.0, postgis_nogist_ms=None)
    text = render_b3(base)
    assert "PostGIS" in text
    assert "| 12 ms | n/a |" in text


def test_b4_states_the_verdict_from_the_data() -> None:
    doc: dict[str, Any] = {
        "rows": 1000,
        "lease_ttl_s": 15,
        "note": "n",
        "all_identical": False,
        "clean": {
            "events": 7,
            "checkpoints": 100,
            "checkpoint_bytes_avg": 20000,
            "checkpoint_ms": {"p50": 2.0, "p95": 9.0},
        },
        "trials": [
            {
                "trial": 0,
                "kill_fraction": 0.5,
                "pending_at_kill": 40,
                "takeover_s": 15.2,
                "drained_after_kill_s": 31,
                "diff_vs_clean": {"events_missing": 1, "events_extra": 0},
            }
        ],
    }
    assert "NOT EMPTY" in render_b4(doc)
    doc["all_identical"] = True
    assert "empty in every trial" in render_b4(doc)


def test_missing_result_is_reported_not_invented(tmp_path: Path) -> None:
    (tmp_path / "b1.json").write_text(json.dumps(B1), "utf-8")
    text = render_all(tmp_path)
    assert "### B1" in text
    assert "Not run: `bench/results/b2.json` is missing." in text


def test_splice_replaces_only_between_the_markers() -> None:
    readme = f"before\n{START}\nold\n{END}\nafter\n"
    out = splice(readme, "new table\n")
    assert out == f"before\n{START}\n\nnew table\n\n{END}\nafter\n"
    assert splice(out, "new table\n") == out  # idempotent


def test_splice_refuses_a_readme_without_markers() -> None:
    with pytest.raises(ValueError, match="markers"):
        splice("no markers here", "x")


def test_readme_matches_the_committed_results() -> None:
    """The check CI runs: edit a result file, forget the README, and this fails."""
    readme = (ROOT / "README.md").read_text("utf-8")
    assert splice(readme, render_all(ROOT / "bench" / "results")) == readme
