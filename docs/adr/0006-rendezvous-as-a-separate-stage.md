# 0006: Rendezvous as a separate single-instance stage

**Status:** accepted (D4)

## Context
Gap and spoof detection need all fixes of one vessel, so they partition by MMSI. A rendezvous needs
two vessels that are close in space, who generally hash to different shards.

## Decision
Trackers forward slow samples (SOG <= 3 kn, at most one per vessel per 60 s) plus per-shard
watermarks to `positions.slow`. One rendezvous stage consumes it, advances to `min_k W_k`, and runs
an H3 (res 7) bucket join each tick followed by a pair state machine (candidate, open at 60 min,
close with hysteresis).

## Why
- H3 buckets turn the O(n^2) pair test into a neighbour lookup: B3 shows 1,108x at 20k vessels
  (316 s against 286 ms). PostGIS `ST_DWithin` with GiST is on par; without an index it is as slow as naive.
- A single instance is simpler than a spatially sharded stage and enough for the working set.

## Consequences
- The stage does not scale horizontally (out of scope for v1).
- Without a port mask, quayside and anchorage pairs inflate baseline alerts (B5: 4,280 on the clean replay).
