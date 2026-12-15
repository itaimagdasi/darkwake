"""Slice 3.1: the pure parts of shard ownership (fair share, lease timing config)."""

import pytest
from pydantic import ValidationError

from darkwake.config import Settings
from darkwake.stream.lease import fair_share, heartbeat_key, lease_key


@pytest.mark.parametrize(
    ("shards", "workers", "share"),
    [
        (8, 1, 8),
        (8, 2, 4),
        (8, 3, 3),  # 3 + 3 + 3 >= 8: the ceiling guarantees every shard has a taker
        (8, 8, 1),
        (8, 20, 1),  # more workers than shards: the extras idle
        (8, 0, 8),  # never zero workers: the caller is one of them
    ],
)
def test_fair_share_is_the_ceiling_of_shards_per_live_worker(
    shards: int, workers: int, share: int
) -> None:
    assert fair_share(shards, workers) == share
    assert fair_share(shards, max(1, workers)) * max(1, workers) >= shards


def test_keys_match_the_design() -> None:
    assert lease_key(3) == "lease:shard:3"
    assert heartbeat_key("w1") == "hb:worker:w1"


def test_lease_renewal_must_be_faster_than_expiry() -> None:
    Settings(lease_ttl_ms=15_000, lease_renew_ms=5_000)
    with pytest.raises(ValidationError, match="lease_renew_ms"):
        Settings(lease_ttl_ms=1_000, lease_renew_ms=1_000)
