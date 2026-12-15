"""Static MMSI -> shard routing (DESIGN §3.1, D1/D2).

A Redis Stream consumer group gives entries to whichever consumer asks next: there is no
key affinity. We get Kafka-style partitions by routing every vessel to one of K streams,
``ais.raw:{0..K-1}``, so each vessel's messages are ordered and have a single writer.

The hash must give the same answer in every process, forever:
- Python's built-in ``hash()`` of ``str``/``bytes`` is salted per process
  (``PYTHONHASHSEED``), so it would send a vessel to a different shard after a restart;
- ``zlib.crc32`` is a fixed, documented function (and in the stdlib).
"""

import zlib

RAW_STREAM_PREFIX = "ais.raw"


def shard_for(mmsi: int, shard_count: int) -> int:
    if shard_count < 1:
        raise ValueError(f"shard_count must be >= 1, got {shard_count}")
    return zlib.crc32(str(mmsi).encode("ascii")) % shard_count


def raw_stream(shard: int) -> str:
    return f"{RAW_STREAM_PREFIX}:{shard}"


def stream_shard(stream: str) -> int:
    """Inverse of :func:`raw_stream`: ``ais.raw:3`` -> 3."""
    prefix, _, number = stream.partition(":")
    if prefix != RAW_STREAM_PREFIX or not number.isdigit():
        raise ValueError(f"not a shard stream: {stream!r}")
    return int(number)
