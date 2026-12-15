"""The Redis-to-hub feed's decoding and de-duplication (no Redis)."""

import json
from typing import cast

import redis.asyncio as aioredis

from darkwake.api.feed import EventFeed
from darkwake.api.hub import EventHub
from darkwake.domain.events import AnomalyEvent, AnomalyStatus, AnomalyType, point_wkt
from darkwake.stream.codec import encode_event

T0 = 1_767_225_600_000


def gap(status: AnomalyStatus, end: int | None = None) -> AnomalyEvent:
    return AnomalyEvent(
        type=AnomalyType.DARK_GAP,
        status=status,
        mmsi=219000123,
        start_ts_ms=T0,
        end_ts_ms=end,
        score=0.5,
        geom_wkt=point_wkt(10.0, 57.0),
        lat=57.0,
        lon=10.0,
        detector_version="t",
    )


def make_feed(memory: int = 100) -> EventFeed:
    # handle() never touches Redis, so the client is not needed.
    return EventFeed(cast(aioredis.Redis, None), EventHub(5), dedupe_memory=memory)


def test_notice_becomes_a_frame_with_rest_shaped_json() -> None:
    frame = make_feed().handle(encode_event(gap(AnomalyStatus.OPEN)))
    assert frame is not None
    assert frame.op == "open"
    body = json.loads(frame.payload)
    assert body["op"] == "open"
    assert body["type"] == "DARK_GAP"
    assert body["start_ts"] == "2026-01-01T00:00:00Z"
    assert body["end_ts"] is None
    assert body["id"] == frame.id


def test_redelivered_notice_is_dropped_but_open_then_close_both_pass() -> None:
    feed = make_feed()
    opened = encode_event(gap(AnomalyStatus.OPEN))
    closed = encode_event(gap(AnomalyStatus.CLOSED, end=T0 + 60_000))
    assert feed.handle(opened) is not None
    assert feed.handle(opened) is None  # a tracker publishing twice after a crash
    assert feed.handle(closed) is not None  # same id, different op: a real transition
    assert feed.handle(closed) is None
    assert feed.skipped_duplicates == 2


def test_dedupe_memory_is_bounded() -> None:
    feed = make_feed(memory=1)
    opened = encode_event(gap(AnomalyStatus.OPEN))
    closed = encode_event(gap(AnomalyStatus.CLOSED, end=T0 + 1))
    feed.handle(opened)
    feed.handle(closed)  # evicts the open
    assert feed.handle(opened) is not None  # forgotten: passes again (bounded memory is the point)


def test_garbage_is_skipped_not_fatal() -> None:
    feed = make_feed()
    assert feed.handle(b"not json") is None
    assert feed.handle(b'{"v":99,"type":"event"}') is None
    assert feed.handle(b'{"v":1,"type":"event","op":"open"}') is None  # fields missing
    assert feed.skipped_undecodable == 3
    assert feed.handle(encode_event(gap(AnomalyStatus.OPEN))) is not None  # still working
