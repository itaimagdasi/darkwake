# 0007: Other rejected alternatives

**Status:** accepted

- **Celery / RQ.** Task queues have no ordering or key affinity, the wrong abstraction for stateful
  stream processing.
- **TimescaleDB.** Useful for time-series rollups, which v1 queries do not need. Plain PostGIS with
  a btree on `positions(ts)` is enough; Timescale can be added later.
- **ML anomaly models.** Opaque and hard to defend line by line. Rule-based detectors with measured
  precision and recall (B5, with ablations) are the stronger statement for v1.
- **pandas in the ingestor.** The CSV is streamed row by row; memory stays flat on a 3 GB day.
