"""``histogram_quantiles``: Prometheus' ``histogram_quantile`` over summed worker histograms."""

import pytest
from common import Sample, histogram_quantiles


def hist(name: str, counts: dict[float, float]) -> Sample:
    """Cumulative bucket samples: ``counts`` maps an upper bound to the count at or below it."""
    return {(f"{name}_bucket", (("le", str(le)),)): n for le, n in counts.items()}


def test_interpolates_linearly_inside_the_bucket() -> None:
    # 100 observations: 50 up to 0.1 s, all 100 up to 0.2 s. p75 is halfway through the
    # second bucket, p50 exactly at the first bound.
    s = hist("h", {0.1: 50, 0.2: 100, float("inf"): 100})
    q = histogram_quantiles([s], "h", [0.5, 0.75])
    assert q["p50"] == pytest.approx(0.1)
    assert q["p75"] == pytest.approx(0.15)


def test_sums_buckets_across_workers() -> None:
    a = hist("h", {1.0: 10, 2.0: 10, float("inf"): 10})
    b = hist("h", {1.0: 0, 2.0: 10, float("inf"): 10})
    q = histogram_quantiles([a, b], "h", [0.5, 0.99])
    # 20 observations; the 10th is the last one in the first bucket.
    assert q["p50"] == pytest.approx(1.0)
    assert q["p99"] == pytest.approx(1.98)


def test_no_observations_is_none_not_zero() -> None:
    assert histogram_quantiles([hist("h", {1.0: 0, float("inf"): 0})], "h", [0.5]) == {"p50": None}
    assert histogram_quantiles([], "h", [0.5]) == {"p50": None}


def test_rank_in_the_overflow_bucket_reports_the_last_finite_bound() -> None:
    s = hist("h", {1.0: 1, float("inf"): 10})
    assert histogram_quantiles([s], "h", [0.99])["p99"] == pytest.approx(1.0)
