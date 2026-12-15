"""Per-vessel duplicate detection (DESIGN §4).

DMA is ~38% exact duplicates: several base stations hear the same transmission and each
logs it. Dropping them here, in the tracker, keeps the ingestor stateless and gives
every vessel exactly one place that decides "have I seen this fix?".

A vessel can have only one fix per second. Anything else arriving for a ``(mmsi, ts)``
we already know is classified by how it differs from the fix we have:

* ``DUPLICATE``   identical in every field: drop silently;
* ``VARIANT``     same position (to ~1 m), but another field differs (SOG, COG, heading,
  status...): the same transmission decoded twice, one copy slightly different;
* ``CONFLICTING`` a different *position* for the same second. Two transmitters claiming
  the same second is an identity/spoofing signal, so it is counted on its own.

**Which copy survives must not depend on arrival order** (P3), or a replayed, shuffled
stream would give different data than the clean one. "First one wins" fails that: measured
on 600 k real rows, 5% shuffle changed which of two conflicting fixes won for 26 of 1,073
vessels. So the survivor is chosen by content: the copy with the smallest
:func:`fingerprint`. This module remembers the smallest it has seen per timestamp, and the
reorder buffer swaps the buffered fix when a smaller one shows up before release.

Memory is bounded: each vessel remembers its last ``window`` timestamps (FIFO). A repeat
that arrives after its original was evicted looks new. The reorder buffer still catches it
while the original is buffered, and refuses it as late once released.

Pure: no I/O, no clock.
"""

from enum import StrEnum

from darkwake.domain.models import PositionReport

# 1e-5 degrees is ~1.1 m of latitude. Rounding to integers (not floats) gives exact,
# hashable, checkpoint-friendly keys: ``round(x, 5)`` would keep float noise around.
POSITION_SCALE = 100_000

# (lat_q, lon_q, lat, lon, sog, cog, heading, nav_status, ship_category, source).
# - The first two items are the position rounded to ~1 m: equal means "the same place".
# - The rest make equal fingerprints mean *equal reports*. Without the exact lat/lon, two
#   copies a few centimetres apart compare equal and the first to arrive would win again.
# - A missing value becomes -1, which no real value equals (they are all >= 0) and which
#   keeps the whole tuple orderable.
type Fingerprint = tuple[int, int, float, float, float, float, int, int, str, str]


def fingerprint(report: PositionReport) -> Fingerprint:
    return (
        round(report.lat * POSITION_SCALE),
        round(report.lon * POSITION_SCALE),
        report.lat,
        report.lon,
        -1.0 if report.sog_kn is None else report.sog_kn,
        -1.0 if report.cog_deg is None else report.cog_deg,
        -1 if report.heading_deg is None else report.heading_deg,
        int(report.nav_status),
        report.ship_category.value,
        report.source,
    )


class DedupeResult(StrEnum):
    NEW = "new"
    DUPLICATE = "duplicate"
    VARIANT = "variant"
    CONFLICTING = "conflicting"


class Deduper:
    def __init__(self, window: int = 32) -> None:
        if window < 1:
            raise ValueError(f"window must be >= 1, got {window}")
        self._window = window
        # mmsi -> {ts_ms: smallest fingerprint seen}. A dict keeps insertion order, so the
        # first key is the oldest arrival: eviction is O(1) with no second structure.
        self._seen: dict[int, dict[int, Fingerprint]] = {}

    def check(self, report: PositionReport) -> DedupeResult:
        """Classify ``report`` against what this vessel already sent for that second."""
        fp = fingerprint(report)
        seen = self._seen.setdefault(report.mmsi, {})
        known = seen.get(report.ts_ms)
        if known is None:
            seen[report.ts_ms] = fp
            if len(seen) > self._window:
                del seen[next(iter(seen))]
            return DedupeResult.NEW
        if fp == known:
            return DedupeResult.DUPLICATE
        if fp < known:
            seen[report.ts_ms] = fp  # remember the survivor, so a repeat of it is a DUPLICATE
        return DedupeResult.VARIANT if fp[:2] == known[:2] else DedupeResult.CONFLICTING

    @property
    def vessels(self) -> int:
        return len(self._seen)
