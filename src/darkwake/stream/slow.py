"""Publish the rendezvous stage's input to ``positions.slow`` (DESIGN §3.2, §3.4, §6.3).

Per batch, each tracker sends, in one pipelined round trip:

    1. the slow samples its shards accepted        (in processing order)
    2. one ``wm`` entry per shard whose ``W_k`` moved   (after the samples it covers)

The order is the contract: the stage trusts ``W_k`` to mean "every sample of this shard up to
here has already arrived", and a stream keeps the order one producer pipelined. Entries of
different shards interleave freely; the stage's clock (``min_k W_k``) does not care.

Same place in the batch as the event notices (§5.2): after the database COMMIT, before the
checkpoint + XACK. A crash before the XACK re-delivers the batch and the same entries are
sent again, so delivery is at-least-once: the stage drops a repeated ``(mmsi, ts)`` sample
and a ``W_k`` only ever moves forward, so repeats change nothing.

No ``MAXLEN``: like ``ais.raw``, this stream has a consumer group, and trimming by length
would delete samples the stage has not read. The volume is small (at most one sample per slow
vessel per minute); trimming acknowledged history is left to the janitor (§3.3).
"""

from collections.abc import Sequence

import redis.asyncio as aioredis

from darkwake.domain.models import PositionReport
from darkwake.stream.codec import PAYLOAD_FIELD, encode_shard_watermark, encode_slow_sample

SLOW_STREAM = "positions.slow"
SLOW_GROUP = "rdv"


class SlowPublisher:
    def __init__(self, client: aioredis.Redis) -> None:
        self._client = client
        self.samples_sent = 0
        self.watermarks_sent = 0

    async def publish(
        self, samples: Sequence[PositionReport], watermarks: Sequence[tuple[int, int]]
    ) -> int:
        """XADD ``samples`` then ``(shard, W_k)`` pairs. Returns the number of entries sent."""
        if not samples and not watermarks:
            return 0
        async with self._client.pipeline(transaction=False) as pipe:
            for report in samples:
                pipe.xadd(SLOW_STREAM, {PAYLOAD_FIELD: encode_slow_sample(report)})
            for shard, ts_ms in watermarks:
                pipe.xadd(SLOW_STREAM, {PAYLOAD_FIELD: encode_shard_watermark(shard, ts_ms)})
            await pipe.execute()
        self.samples_sent += len(samples)
        self.watermarks_sent += len(watermarks)
        return len(samples) + len(watermarks)
