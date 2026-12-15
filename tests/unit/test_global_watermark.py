"""The rendezvous stage's clock: the minimum shard watermark (DESIGN §3.4)."""

import orjson
import pytest

from darkwake.tracking.global_watermark import GlobalWatermark


def test_waits_for_every_shard_before_claiming_anything() -> None:
    w = GlobalWatermark(3)
    assert w.observe(0, 1000) is None
    assert w.observe(1, 2000) is None
    assert w.reported == 2
    assert w.observe(2, 1500) == 1000  # the slowest shard decides


def test_is_the_minimum_and_follows_the_slowest_shard() -> None:
    w = GlobalWatermark(2)
    w.observe(0, 5000)
    assert w.observe(1, 100) == 100
    assert w.observe(1, 4000) == 4000
    assert w.observe(0, 9000) == 4000  # shard 1 still holds it back


def test_a_shard_watermark_never_moves_backwards() -> None:
    w = GlobalWatermark(1)
    w.observe(0, 5000)
    assert w.observe(0, 3000) == 5000  # a redelivered, older entry changes nothing
    assert w.shard(0) == 5000


def test_a_duplicate_is_a_no_op() -> None:
    w = GlobalWatermark(2)
    w.observe(0, 10)
    w.observe(1, 20)
    assert w.observe(1, 20) == 10


@pytest.mark.parametrize("shard", [-1, 2])
def test_a_shard_outside_the_configured_range_is_refused(shard: int) -> None:
    with pytest.raises(ValueError, match="outside"):
        GlobalWatermark(2).observe(shard, 1)


def test_needs_at_least_one_shard() -> None:
    with pytest.raises(ValueError, match=">= 1"):
        GlobalWatermark(0)


def test_snapshot_round_trip_through_json() -> None:
    a = GlobalWatermark(3)
    a.observe(2, 30)
    a.observe(0, 10)
    b = GlobalWatermark(3)
    b.restore(orjson.loads(orjson.dumps(a.snapshot())))
    assert b.value is None
    assert b.observe(1, 20) == 10
