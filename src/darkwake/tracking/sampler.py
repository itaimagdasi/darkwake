"""Track sampling: the persistence half of D5 (DESIGN §5.1).

For each vessel, the first *accepted* fix in each event-time bucket (``floor(ts / 10 s)``)
is stored; the rest are not. It sits **after** the detectors and only decides what to
write, so it cannot change what Spoof or Gap see, including Spoof's one-fix lookahead.

The last stored bucket per vessel is state, and it is checkpointed with the rest (§5.2).
Otherwise a restart would forget it and store a second fix of a bucket it had already
stored, and the stored rows would depend on where the process happened to be killed (P3).

Accepted fixes reach the sampler in event-time order per vessel, so buckets only grow;
``<=`` (not ``==``) keeps a stray older fix from re-opening a closed bucket.

Pure: no I/O, no clock.
"""

from typing import Final

from darkwake.domain.models import PositionReport
from darkwake.tracking.snapshot import Snapshot

DEFAULT_BUCKET_MS: Final = 10_000


class TrackSampler:
    def __init__(self, bucket_ms: int = DEFAULT_BUCKET_MS) -> None:
        if bucket_ms < 1:
            raise ValueError("bucket_ms must be >= 1")
        self.bucket_ms = bucket_ms
        self._last_bucket: dict[int, int] = {}  # mmsi -> newest bucket already stored

    def __len__(self) -> int:
        return len(self._last_bucket)

    def admit(self, report: PositionReport) -> bool:
        """True if ``report`` is the first of its bucket, i.e. it should be stored."""
        bucket = report.ts_ms // self.bucket_ms
        last = self._last_bucket.get(report.mmsi)
        if last is not None and bucket <= last:
            return False
        self._last_bucket[report.mmsi] = bucket
        return True

    # ------------------------------------------------------------------ checkpoint (§5.2)

    def snapshot(self) -> Snapshot:
        """``[[mmsi, bucket], ...]``. The bucket width is config, not state: not saved."""
        return [[mmsi, bucket] for mmsi, bucket in self._last_bucket.items()]

    def restore(self, data: Snapshot) -> None:
        self._last_bucket = {int(mmsi): int(bucket) for mmsi, bucket in data}
