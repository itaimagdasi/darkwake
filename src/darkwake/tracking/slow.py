"""Slow-vessel sampling: what the trackers repartition for the rendezvous stage (DESIGN §6.3).

A rendezvous needs two vessels that stay *close and slow*; vessels A and B usually live on
different shards, so no tracker can see the pair. Each tracker therefore forwards a thin,
downsampled stream of the slow vessels it owns into ``positions.slow``, and a stage keyed by
*space* does the join. This module decides which accepted fixes go there:

* at most one per vessel per ``interval_ms`` of event time (60 s): the join runs on 60 s
  ticks, so a faster feed would only cost Redis memory;
* only when ``SOG <= max_sog_kn`` (3 kn). An unknown SOG is not "slow": no sample;
* never from vessels that legitimately stay alongside other ships: tugs, pilots, SAR craft
  and port tenders.

It sits after the spoof detector (only *accepted* fixes) and beside the track sampler: it
decides what to forward and cannot change what a detector sees. The last emission time per
vessel is state, checkpointed with the rest (§5.2), so the forwarded samples do not depend on
where the process was restarted (P3).

Pure: no I/O, no clock.
"""

from typing import Final

from darkwake.domain.models import PositionReport, ShipCategory
from darkwake.tracking.snapshot import Snapshot

DEFAULT_INTERVAL_MS: Final = 60_000
DEFAULT_MAX_SOG_KN: Final = 3.0
EXCLUDED_CATEGORIES: Final = frozenset(
    {ShipCategory.TUG, ShipCategory.PILOT, ShipCategory.SAR, ShipCategory.PORT_TENDER}
)


class SlowSampler:
    def __init__(
        self, interval_ms: int = DEFAULT_INTERVAL_MS, max_sog_kn: float = DEFAULT_MAX_SOG_KN
    ) -> None:
        if interval_ms < 1:
            raise ValueError("interval_ms must be >= 1")
        if max_sog_kn < 0:
            raise ValueError("max_sog_kn must be >= 0")
        self.interval_ms = interval_ms
        self.max_sog_kn = max_sog_kn
        self._last_ts: dict[int, int] = {}  # mmsi -> event time of its last forwarded sample

    def __len__(self) -> int:
        return len(self._last_ts)

    def admit(self, report: PositionReport) -> bool:
        """True if ``report`` should be forwarded to the rendezvous stage."""
        if report.ship_category in EXCLUDED_CATEGORIES:
            return False
        if report.sog_kn is None or report.sog_kn > self.max_sog_kn:
            return False
        last = self._last_ts.get(report.mmsi)
        # ``<`` not ``<=`` on the gap: exactly one interval later is due. A stray older fix
        # (negative gap) never re-opens the past.
        if last is not None and report.ts_ms - last < self.interval_ms:
            return False
        self._last_ts[report.mmsi] = report.ts_ms
        return True

    # ------------------------------------------------------------------ checkpoint (§5.2)

    def snapshot(self) -> Snapshot:
        """``[[mmsi, ts_ms], ...]``. Interval and threshold are config, not state."""
        return [[mmsi, ts] for mmsi, ts in self._last_ts.items()]

    def restore(self, data: Snapshot) -> None:
        self._last_ts = {int(mmsi): int(ts) for mmsi, ts in data}
