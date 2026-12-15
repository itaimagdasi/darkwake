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
from darkwake.domain.models import NavStatus, PositionReport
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


def through_json(p: ShardProcessor) -> ShardProcessor:
    """What a checkpoint does: snapshot -> bytes -> a brand-new processor."""
    fresh = ShardProcessor(CFG)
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


def test_glitch_is_dropped_and_late_fixes_are_stored() -> None:
    p = ShardProcessor(CFG)
    out = Effects()
    feed(p, messages(), out)
    p.drain(out)
    assert p.stats.glitches_dropped == 1
    glitch_ts = T0 + 40 * 60_000
    stored = {(r.mmsi, r.ts_ms) for r in out.positions}
    assert (GLITCHY, glitch_ts) not in stored
    assert (GLITCHY, glitch_ts - 20_000) in stored


def test_every_event_anchor_fix_is_among_the_stored_positions() -> None:
    out = uninterrupted()
    stored = {(r.mmsi, r.ts_ms) for r in out.positions}
    for e in out.events:
        assert (e.mmsi, e.start_ts_ms) in stored, e.key
        if e.end_ts_ms is not None:
            assert (e.mmsi, e.end_ts_ms) in stored, e.key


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
    p = ShardProcessor(CFG)
    out = Effects()
    start = 0
    for point in points:
        feed(p, msgs[start:point], out)
        p = through_json(p)  # the old one is gone, as after a crash
        start = point
    feed(p, msgs[start:], out)
    p.drain(out)
    expected = uninterrupted()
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
