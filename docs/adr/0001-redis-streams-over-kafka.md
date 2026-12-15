# 0001: Redis Streams instead of Kafka

**Status:** accepted (DESIGN D3, section 12)

## Context
The pipeline needs a durable, ordered, replayable log with consumer groups and acknowledgement.
Kafka is the standard tool for that.

## Decision
Use Redis 7.4 Streams (AOF, fsync every second). Partitions, ownership and recovery are built
explicitly on top (ADR 0002, 0003).

## Why
- One small container instead of a broker cluster; the whole stack starts with one command on a laptop.
- Building partitioning, ownership and crash recovery is the point of the project, and Redis
  exposes the primitives (consumer groups, the pending list, `XAUTOCLAIM`, Lua) without hiding them.
- Redis also holds leases, epochs and checkpoints, so there is one stateful dependency besides Postgres.

## Consequences
- No native partitions or retention policy: shards are separate streams, and a janitor trims only
  fully acknowledged history (`MAXLEN` would silently drop unread entries).
- Durability is "at most about 1 s of writes lost" on a Redis crash, not replicated.
- Memory bounds come from ingestor backpressure on `XINFO GROUPS` lag.

## Switch to Kafka when
Data no longer fits in memory on one node, you need multi-day retention with independent
re-readers, or ownership has to survive Redis loss. The tracker's shard contract maps onto Kafka
partitions one to one.
