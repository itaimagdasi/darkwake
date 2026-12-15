import pytest

from darkwake.stream.sharding import raw_stream, stream_shard


@pytest.mark.parametrize("shard", [0, 1, 7, 15, 1023])
def test_stream_shard_inverts_raw_stream(shard: int) -> None:
    assert stream_shard(raw_stream(shard)) == shard


@pytest.mark.parametrize("name", ["deadletter", "ais.raw:", "ais.raw:x", "other:3", "ais.raw:-1"])
def test_stream_shard_rejects_other_streams(name: str) -> None:
    with pytest.raises(ValueError, match="not a shard stream"):
        stream_shard(name)
