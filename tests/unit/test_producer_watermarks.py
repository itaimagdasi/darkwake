from typing import Any, cast

import orjson
import pytest

from darkwake.domain.models import PositionReport
from darkwake.stream.codec import PAYLOAD_FIELD
from darkwake.stream.producer import ShardedProducer
from darkwake.stream.sharding import raw_stream, shard_for

K = 4


class FakePipeline:
    def __init__(self, sink: list[tuple[str, bytes]]) -> None:
        self.sink = sink
        self.queued: list[tuple[str, bytes]] = []

    def xadd(self, stream: str, fields: dict[str, bytes]) -> None:
        self.queued.append((stream, fields[PAYLOAD_FIELD]))

    def execute(self) -> None:
        self.sink += self.queued


class FakeRedis:
    def __init__(self) -> None:
        self.entries: list[tuple[str, bytes]] = []
        self.pipelines = 0

    def pipeline(self, transaction: bool) -> FakePipeline:
        assert transaction is False
        self.pipelines += 1
        return FakePipeline(self.entries)


def make(batch_size: int = 200) -> tuple[ShardedProducer, FakeRedis]:
    client = FakeRedis()
    return ShardedProducer(cast(Any, client), K, batch_size, wall_ms=lambda: 0), client


def report(mmsi: int, ts_ms: int) -> PositionReport:
    return PositionReport(mmsi=mmsi, ts_ms=ts_ms, lat=57.0, lon=10.0, source="test")


def test_a_heartbeat_goes_to_every_shard() -> None:
    producer, client = make()

    producer.add_watermark(5_000)
    producer.flush()

    assert [s for s, _ in client.entries] == [raw_stream(k) for k in range(K)]
    assert {orjson.loads(p)["ts"] for _, p in client.entries} == {5_000}
    assert (producer.sent, producer.watermarks_sent) == (0, K)


def test_heartbeat_is_queued_after_the_fixes_already_added_in_its_shard() -> None:
    producer, client = make()
    mmsi = 219_000_001
    shard = shard_for(mmsi, K)

    producer.add(report(mmsi, 1_000))
    producer.add_watermark(1_000)
    producer.add(report(mmsi, 2_000))
    producer.flush()

    kinds = [orjson.loads(p)["type"] for s, p in client.entries if s == raw_stream(shard)]
    assert kinds == ["pos", "wm", "pos"]


def test_counters_stay_right_when_a_heartbeat_straddles_a_batch_boundary() -> None:
    producer, client = make(batch_size=3)  # K=4 heartbeat entries: flushes mid-heartbeat

    producer.add_watermark(1_000)
    producer.add(report(219_000_001, 1_000))
    producer.flush()

    assert len(client.entries) == K + 1
    assert (producer.sent, producer.watermarks_sent) == (1, K)


@pytest.mark.parametrize("batch_size", [1, 2, 7, 200])
def test_every_entry_is_sent_exactly_once_whatever_the_batch_size(batch_size: int) -> None:
    producer, client = make(batch_size)

    for i in range(20):
        producer.add_watermark(i * 1000)
        producer.add(report(219_000_001 + i, i * 1000))
    producer.flush()

    assert len(client.entries) == 20 * (K + 1)
    assert (producer.sent, producer.watermarks_sent) == (20, 20 * K)
