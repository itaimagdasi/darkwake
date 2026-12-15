# 0005: At-least-once delivery plus idempotent writes

**Status:** accepted (P4)

## Decision
Messages may be delivered more than once. Every write carries a key so a duplicate changes nothing:
`positions` and `anomaly_events` inserts are `ON CONFLICT DO NOTHING` on deterministic identities,
and the checkpoint and ack are one atomic Lua step. Postgres is committed before the checkpoint, so
a crash between them replays the batch into the same rows.

## Why not exactly-once
It would need a transaction spanning Redis and Postgres. Idempotence gives the same visible result
with a much smaller mechanism, and it is testable: B4 kills a tracker five times and the event set
diff against the clean run is empty each time.

## Consequences
- Event identity must be deterministic: a function of the detector inputs, never of arrival order or wall time.
- Live clients also get at-least-once frames and upsert by event id.
