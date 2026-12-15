# 0004: Event time only, watermarks with bounded lateness

**Status:** accepted (principle P1)

## Decision
Detectors see only timestamps from the data. Wall time is used for metrics. Each shard has a
watermark `W_k = max_event_ts - ALLOWED_LATENESS` (60 s); a per-shard reorder heap releases fixes in
event-time order once the watermark passes them, and gap deadlines fire only on the watermark.
Idle shards would freeze the watermark, so the ingestor adds a heartbeat to every shard when event
time enters a new 5 s bucket.

## Why
Replay at any speed, a crash replay, and a live feed all produce the same events (determinism, P3),
which is what makes the evaluation and the recovery test possible.

## Consequences
- Alert latency includes the lateness wait. B2 measures it: p50 39 ms with no lateness against
  2.4 s with 60 s (at 24x replay, the buffer costs lateness divided by the speed-up).
- Disorder beyond `ALLOWED_LATENESS` cannot be repaired: the fix is counted as late, dropped from
  detection and stored with `kind='LATE'`.
- Which duplicate copy survives is chosen by content, not arrival, so shuffled input gives the same events.
