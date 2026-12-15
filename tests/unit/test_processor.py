"""Slice 2.5, pure half: the shard processor, its gap clock, and restart-from-snapshot.

The property that makes crash recovery correct is checked here without Redis or Postgres:
for any split of the input, "process, snapshot, *encode to JSON*, restore into a fresh
processor, process the rest" produces exactly the effects of one uninterrupted run.
"""

from collections import Counter
from collections.abc import Mapping
from functools import cache

import orjson
import pytest
from hypothesis import given, settings
from hypothesis import strategies as st

from darkwake.domain.events import AnomalyEvent
from darkwake.domain.models import NavStatus, PositionKind, PositionReport
from darkwake.tracking.processor import Effects, ProcessorConfig, ShardProcessor
from darkwake.tracking.snapshot import SnapshotVersionError
from scenario import DARK, DARK_FOREVER, GLITCHY, HELD, JUMPER, T0, Message, scenario

CFG = ProcessorConfig()


class Unguarded(ShardProcessor):
    """The 2.4 wiring: no deferral for spoof holds. Kept only to show the bug."""

    def gap_deferred(self) -> Mapping[int, int]:
        return {}


def feed(p: ShardProcessor, messages: list[Message], out: Effects) -> None:
    for m in messages:
        if isinstance(m, int):
            p.on_watermark(m, out)
        else:
            p.on_position(m, out)


def run(messages: list[Message], p: ShardProcessor | None = None) -> Effects:
    p = p or ShardProcessor(CFG)
    out = Effects()
    feed(p, messages, out)
    p.drain(out)
    return out


def through_json(p: ShardProcessor, cfg: ProcessorConfig = CFG) -> ShardProcessor:
    """What a checkpoint does: snapshot -> bytes -> a brand-new processor."""
    fresh = ShardProcessor(cfg)
    fresh.restore(orjson.loads(orjson.dumps(p.snapshot())))
    return fresh


@cache
def messages() -> list[Message]:
    return scenario()


@cache
def uninterrupted() -> Effects:
    return run(messages())


def summary(events: list[AnomalyEvent]) -> Counter[tuple[str, str, int]]:
    return Counter((e.type.value, e.status.value, e.mmsi) for e in events)


# ------------------------------------------------------------------ wiring


def test_scenario_produces_exactly_the_designed_events() -> None:
    assert summary(uninterrupted().events) == Counter(
        {
            ("DARK_GAP", "OPEN", DARK): 1,
            ("DARK_GAP", "CLOSED", DARK): 1,
            ("DARK_GAP", "OPEN", DARK_FOREVER): 1,  # still dark at the end: never closed
            ("TELEPORT", "CLOSED", JUMPER): 1,
            ("TELEPORT", "CLOSED", HELD): 1,
            ("DARK_GAP", "OPEN", HELD): 1,
            ("DARK_GAP", "CLOSED", HELD): 1,
        }
    )
    assert all(e.mmsi != GLITCHY for e in uninterrupted().events)  # glitch: no alert


def test_gap_close_measures_the_whole_silence() -> None:
    [close] = [e for e in uninterrupted().events if e.mmsi == DARK and e.end_ts_ms is not None]
    assert close.details["duration_min"] == pytest.approx(50 + 1 / 3)  # last fix 59:40
    assert close.details["implied_kn"] == pytest.approx(12.0, rel=1e-3)
    assert close.geom_wkt.startswith("LINESTRING(")


# ------------------------------------------------------------------ D5 persistence policy (2.6)

# Wider than the scenario's 20 s step, so the sampler really drops two fixes in three.
SPARSE = ProcessorConfig(sample_bucket_ms=60_000)


def kinds_of(out: Effects, mmsi: int) -> dict[int, PositionKind]:
    """ts -> kind as the database would keep it: the first request for a (mmsi, ts) wins."""
    kinds: dict[int, PositionKind] = {}
    for f in out.positions:
        if f.report.mmsi == mmsi:
            kinds.setdefault(f.report.ts_ms, f.kind)
    return kinds


def stored_rows(out: Effects) -> dict[tuple[int, int], PositionKind]:
    rows: dict[tuple[int, int], PositionKind] = {}
    for f in out.positions:
        rows.setdefault((f.report.mmsi, f.report.ts_ms), f.kind)
    return rows


def test_glitch_is_stored_as_evidence_and_never_as_a_sample() -> None:
    p = ShardProcessor(CFG)
    out = Effects()
    feed(p, messages(), out)
    p.drain(out)
    assert p.stats.glitches == 1
    glitch_ts = T0 + 40 * 60_000
    kinds = kinds_of(out, GLITCHY)
    assert kinds[glitch_ts] is PositionKind.GLITCH
    assert kinds[glitch_ts - 20_000] is PositionKind.SAMPLED  # its neighbours are track
    assert sum(k is PositionKind.GLITCH for k in kinds.values()) == 1


def test_a_late_fix_is_stored_as_late_whatever_its_bucket() -> None:
    p = ShardProcessor(ProcessorConfig(allowed_lateness_ms=0))
    out = Effects()
    for t in (100, 200):  # W = 200 s: both released, bucket of 200 s taken
        p.on_position(_fix(t), out)
    p.on_position(_fix(150), out)  # behind a released fix of its own vessel
    p.on_position(_fix(205), out)  # same 10 s bucket as 200 s: not sampled
    assert {f.report.ts_ms: f.kind for f in out.positions} == {
        100_000: PositionKind.SAMPLED,
        200_000: PositionKind.SAMPLED,
        150_000: PositionKind.LATE,
    }


def test_sampling_keeps_the_first_fix_of_each_bucket_and_detection_sees_them_all() -> None:
    p = ShardProcessor(ProcessorConfig(allowed_lateness_ms=0))
    out = Effects()
    for t in range(0, 120, 3):  # 40 fixes, every 3 s: 4 per 10 s bucket (3-4, rounding)
        p.on_position(_fix(t), out)
    assert p.stats.accepted == 40  # the detectors saw every one
    stored = sorted(f.report.ts_ms // 1000 for f in out.positions)
    assert stored == [t for t in range(0, 120, 3) if t % 10 < 3]  # first of each 10 s bucket
    assert {f.kind for f in out.positions} == {PositionKind.SAMPLED}


def test_events_do_not_depend_on_the_sampling_rate() -> None:
    """The sampler sits after the detectors: it cannot change what they decide (D5 rule 1)."""
    events = {}
    for bucket_ms in (1, 10_000, 600_000):
        events[bucket_ms] = run(
            messages(), ShardProcessor(ProcessorConfig(sample_bucket_ms=bucket_ms))
        ).events
    assert events[10_000] == events[1] == events[600_000]


def test_stored_row_count_follows_the_bucket_width() -> None:
    fine = stored_rows(run(messages(), ShardProcessor(ProcessorConfig(sample_bucket_ms=1))))
    coarse = stored_rows(run(messages(), ShardProcessor(SPARSE)))
    assert set(coarse) < set(fine)
    assert len(coarse) < len(fine) / 2


def test_every_event_anchor_fix_is_stored_even_when_sampling_would_drop_it() -> None:
    """D5 rule 3, with a bucket (60 s) three times the reporting step so fixes really drop."""
    out = run(messages(), ShardProcessor(SPARSE))
    rows = stored_rows(out)
    anchored = 0
    for e in out.events:
        assert (e.mmsi, e.start_ts_ms) in rows, e.key
        if e.end_ts_ms is not None:
            assert (e.mmsi, e.end_ts_ms) in rows, e.key
        if e.type.value == "TELEPORT":
            assert (e.mmsi, int(str(e.details["from_ts_ms"]))) in rows, e.key  # p1
            anchored += 1
    assert anchored == 2


def test_a_teleport_stores_p1_p2_and_the_confirming_p3_but_not_what_follows() -> None:
    p = ShardProcessor(ProcessorConfig(allowed_lateness_ms=0, sample_bucket_ms=3_600_000))
    out = Effects()
    for t, east in ((0, 0.0), (20, 100.0), (40, 100.0), (60, 100.0)):
        p.on_position(_fix(t, east_km=east), out)
    assert [e.type.value for e in out.events] == ["TELEPORT"]
    assert kinds_of(out, A) == {
        0: PositionKind.SAMPLED,  # p1: first of its (hour) bucket
        20_000: PositionKind.ANCHOR,  # p2
        40_000: PositionKind.ANCHOR,  # p3, the fix that confirmed it
    }


def test_a_gap_stores_its_last_seen_and_reappearance_fixes_as_anchors() -> None:
    out = run(messages(), ShardProcessor(SPARSE))
    [close] = [e for e in out.events if e.mmsi == DARK and e.end_ts_ms is not None]
    kinds = kinds_of(out, DARK)
    # 60 s buckets over 20 s steps: these two are not first-in-bucket, so only the anchor
    # rule can have stored them.
    assert close.start_ts_ms % 60_000 != 0
    assert close.end_ts_ms is not None
    assert kinds[close.start_ts_ms] is PositionKind.ANCHOR
    assert kinds[close.end_ts_ms] is PositionKind.ANCHOR


def test_last_seen_of_a_gap_that_never_closes_is_still_stored() -> None:
    out = run(messages(), ShardProcessor(SPARSE))
    [opened] = [e for e in out.events if e.mmsi == DARK_FOREVER]
    assert (DARK_FOREVER, opened.start_ts_ms) in stored_rows(out)


# ------------------------------------------------------------------ spoof-hold guard (carry-over)


def test_without_the_guard_a_held_spoof_fix_makes_a_false_short_gap() -> None:
    """The bug the guard fixes, reproduced: OPEN at the old place, CLOSE 20 s later."""
    events = run(messages(), Unguarded(CFG)).events
    held_closes = [
        e for e in events if e.mmsi == HELD and e.type.value == "DARK_GAP" and e.end_ts_ms
    ]
    durations = sorted(float(str(e.details.get("duration_min", 0))) for e in held_closes)
    assert durations[0] == pytest.approx(1 / 3)  # 20 s: the vessel was never silent


def test_with_the_guard_the_only_gap_is_the_real_silence() -> None:
    gaps = [e for e in uninterrupted().events if e.mmsi == HELD and e.type.value == "DARK_GAP"]
    [close] = [e for e in gaps if e.end_ts_ms is not None]
    assert close.start_ts_ms == T0 + 70 * 60_000  # from the (confirmed) jump point...
    assert close.end_ts_ms == T0 + 115 * 60_000  # ...to the next fix: 45 min of silence


def _fix(t_s: int, east_km: float = 0.0, mmsi: int = 219_000_001) -> PositionReport:
    return PositionReport(
        mmsi=mmsi,
        ts_ms=t_s * 1000,
        lat=57.0 + t_s * 0.0001 / 20,
        lon=10.0 + east_km / 60.56,
        sog_kn=12.0,
        nav_status=NavStatus.UNDER_WAY_USING_ENGINE,
        source="test",
    )


A, B = 219_000_001, 219_000_002


def test_a_held_vessel_never_delays_another_vessels_gap() -> None:
    """No head-of-line blocking: B's spoof hold defers B's deadline, and only B's."""
    p = ShardProcessor(ProcessorConfig(allowed_lateness_ms=0))
    out = Effects()
    for t in range(0, 240, 20):  # both established, sailing; last fixes at 220 s
        p.on_position(_fix(t, mmsi=A), out)
        p.on_position(_fix(t, mmsi=B), out)
    p.on_position(_fix(240, east_km=100, mmsi=B), out)  # B jumps: held, then silence
    assert B in p.gap_deferred()

    p.on_watermark(3_000_000, out)  # past both deadlines (220 s + 30 min = 2,020 s)

    [opened] = out.events
    assert (opened.mmsi, opened.status.value, opened.start_ts_ms) == (A, "OPEN", 220_000)
    assert p.gap.stats.deferred == 1  # B's deadline: kept back, not fired
    assert p.gap.armed == 1

    out.events.clear()
    p.on_position(_fix(3100, east_km=100, mmsi=B), out)  # plausible from the jump: real
    assert summary(out.events) == Counter(
        {("TELEPORT", "CLOSED", B): 1, ("DARK_GAP", "OPEN", B): 1, ("DARK_GAP", "CLOSED", B): 1}
    )
    [close] = [e for e in out.events if e.type.value == "DARK_GAP" and e.end_ts_ms]
    assert (close.start_ts_ms, close.end_ts_ms) == (240_000, 3_100_000)  # the real silence
    assert B not in p.gap_deferred()


def test_a_held_vessel_that_turns_out_silent_still_gets_its_gap() -> None:
    """The deferred deadline survives the hold: a glitch, then a long silence, is a gap."""
    p = ShardProcessor(ProcessorConfig(allowed_lateness_ms=0))
    out = Effects()
    for t in range(0, 240, 20):
        p.on_position(_fix(t, mmsi=B), out)
    p.on_position(_fix(240, east_km=100, mmsi=B), out)  # held
    p.on_watermark(3_000_000, out)
    assert out.events == []  # deferred
    p.on_position(_fix(3100, mmsi=B), out)  # back on the old track: the jump was a glitch
    [opened, closed] = out.events
    assert opened.details["deadline_ms"] == 2_020_000  # the original deadline, unchanged
    assert (closed.start_ts_ms, closed.end_ts_ms) == (220_000, 3_100_000)


# ------------------------------------------------------------------ restart = never stopped


@settings(max_examples=40, deadline=None)
@given(cuts=st.lists(st.integers(0, 10**9), min_size=1, max_size=3))
def test_restart_from_snapshot_at_any_points_changes_nothing(cuts: list[int]) -> None:
    msgs = messages()
    points = sorted(c % (len(msgs) + 1) for c in cuts)
    p = ShardProcessor(SPARSE)
    out = Effects()
    start = 0
    for point in points:
        feed(p, msgs[start:point], out)
        p = through_json(p, SPARSE)  # the old one is gone, as after a crash
        start = point
    feed(p, msgs[start:], out)
    p.drain(out)
    expected = run(msgs, ShardProcessor(SPARSE))  # sampler state must survive the restart
    assert out.events == expected.events
    assert out.positions == expected.positions


def test_snapshot_round_trips_to_the_same_snapshot() -> None:
    msgs = messages()
    p = ShardProcessor(CFG)
    feed(p, msgs[: len(msgs) // 2], Effects())
    assert p.spoof.held + p.pipeline.buffered > 0  # mid-stream: something is in flight
    snap = orjson.loads(orjson.dumps(p.snapshot()))
    assert through_json(p).snapshot() == snap


def test_restore_refuses_another_snapshot_version() -> None:
    snap = ShardProcessor(CFG).snapshot()
    snap["v"] = 999
    with pytest.raises(SnapshotVersionError):
        ShardProcessor(CFG).restore(snap)
