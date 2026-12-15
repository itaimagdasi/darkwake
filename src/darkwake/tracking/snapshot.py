"""Plain-data snapshots of the per-shard state, for checkpoints (DESIGN §5.2).

Every stateful piece of the functional core (dedupe, reorder buffer, watermark, spoof and
gap detectors, deadline heap) can turn itself into *JSON-shaped* data (dicts with string
keys, lists, numbers, strings, ``None``) and be rebuilt from it. The shell decides how to
encode and where to store it; the core never learns about Redis (P2).

The contract every ``snapshot()``/``restore()`` pair must meet, checked by property tests:

    run(messages[:i]); restore(snapshot()); run(messages[i:])  ==  run(messages)

for every split point ``i``: the same outputs, in the same order. That is what makes a
restart from a checkpoint indistinguishable from never having stopped (P3).

Maps keyed by integers become lists of pairs (JSON keys are strings), in insertion order,
because some of that order is behaviour: dedupe evicts its *oldest* entry first.

Pure: no I/O, no clock.
"""

from typing import Any

from darkwake.domain.models import NavStatus, PositionReport, ShipCategory

# JSON-shaped data. ``Any`` on purpose: the shape is checked by the restore functions (and
# by round-trip tests), and a precise recursive type would only add casts at every use.
type Snapshot = Any

# Bump when the layout changes. A checkpoint with another version is refused rather than
# misread: the fix is a replay from the stream, which is always possible (P3).
SNAPSHOT_VERSION = 3  # 2: + per-vessel last stored bucket (D5 sampler); 3: + slow sampler


class SnapshotVersionError(ValueError):
    """A snapshot written by an incompatible version of this code."""


def report_row(r: PositionReport) -> list[Any]:
    """A fix as a compact list: ~3x smaller than a dict with field names."""
    return [
        r.mmsi,
        r.ts_ms,
        r.lat,
        r.lon,
        r.sog_kn,
        r.cog_deg,
        r.heading_deg,
        int(r.nav_status),
        r.ship_category.value,
        r.source,
    ]


def report_from_row(row: list[Any]) -> PositionReport:
    """Inverse of :func:`report_row`. Validates: a corrupt checkpoint fails loudly here."""
    mmsi, ts_ms, lat, lon, sog, cog, hdg, nav, ship, source = row
    return PositionReport(
        mmsi=mmsi,
        ts_ms=ts_ms,
        lat=lat,
        lon=lon,
        sog_kn=sog,
        cog_deg=cog,
        heading_deg=hdg,
        nav_status=NavStatus(nav),
        ship_category=ShipCategory(ship),
        source=source,
    )
