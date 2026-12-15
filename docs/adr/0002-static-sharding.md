# 0002: K static shard streams

**Status:** accepted (D1, D2)

## Context
One stream with one consumer group gives an entry to whichever consumer asks next. Two workers
could then handle the same vessel concurrently and race on its state.

## Decision
`shard(mmsi) = crc32(str(mmsi)) % K`, stream `ais.raw:{shard}`, K = 8 fixed. At any moment exactly
one worker owns a shard, so each vessel has a single writer and keeps its order.

## Why
- `crc32` is stable across processes; Python's `hash()` is salted per process and would reroute a
  vessel after a restart. It also avoids coupling balance to the digits of the MMSI.
- K = 8 is larger than the planned worker count (up to 4), so workers can be added without
  changing K.

## Consequences
- Changing K means draining and replaying; this is documented, not automated.
- Skew is possible (a busy shard); measured in the B1 scaling table (1.85x at 2 trackers, 3.13x at 4).
