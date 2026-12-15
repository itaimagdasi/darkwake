import os
import subprocess
import sys
from collections import Counter

import pytest

from darkwake.stream.sharding import raw_stream, shard_for

# Pinned forever: if any of these change, every existing stream is routed wrongly.
GOLDEN_K8 = {
    219017081: 2,
    470689000: 5,
    248886000: 5,
    219027899: 1,
    219012003: 4,
    266331000: 6,
}


def test_golden_shard_assignments_never_change() -> None:
    assert {mmsi: shard_for(mmsi, 8) for mmsi in GOLDEN_K8} == GOLDEN_K8


@pytest.mark.parametrize("seed", ["0", "1", "12345", "random"])
def test_assignment_is_identical_in_fresh_processes_with_any_hash_seed(seed: str) -> None:
    # The bug this guards against: hash(str) changes with PYTHONHASHSEED, crc32 doesn't.
    code = (
        "from darkwake.stream.sharding import shard_for;"
        f"print([shard_for(m, 8) for m in {sorted(GOLDEN_K8)}])"
    )
    env = os.environ | {"PYTHONHASHSEED": seed}
    out = subprocess.run(
        [sys.executable, "-c", code], env=env, capture_output=True, text=True, check=True
    ).stdout

    assert out.strip() == str([GOLDEN_K8[m] for m in sorted(GOLDEN_K8)])


def test_builtin_hash_would_not_have_been_stable() -> None:
    # Documents *why* crc32: the same string hashes differently under two seeds.
    code = "print(hash('219017081'))"
    results = {
        subprocess.run(
            [sys.executable, "-c", code],
            env=os.environ | {"PYTHONHASHSEED": seed},
            capture_output=True,
            text=True,
            check=True,
        ).stdout
        for seed in ("1", "2")
    }
    assert len(results) == 2


def test_real_looking_mmsis_spread_evenly_over_shards() -> None:
    # Danish-flag MMSIs are clustered (2190xxxxx); a good hash still spreads them evenly.
    counts = Counter(shard_for(mmsi, 8) for mmsi in range(219_000_000, 219_016_000))

    assert set(counts) == set(range(8))
    assert max(counts.values()) / min(counts.values()) < 1.1


@pytest.mark.parametrize("k", [1, 3, 8, 64])
def test_shard_is_always_in_range(k: int) -> None:
    assert all(0 <= shard_for(mmsi, k) < k for mmsi in range(201_000_000, 201_001_000))


def test_shard_count_must_be_positive() -> None:
    with pytest.raises(ValueError, match="shard_count"):
        shard_for(219017081, 0)


def test_stream_key_format() -> None:
    assert raw_stream(3) == "ais.raw:3"
