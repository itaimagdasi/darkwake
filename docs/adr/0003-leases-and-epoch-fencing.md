# 0003: Leases with epoch fencing

**Status:** accepted (D3)

## Context
Shard ownership must move when a worker dies, but a worker that is only slow (a "zombie") may wake
up and still believe it owns the shard.

## Decision
- `lease:shard:{k}` is `SET NX PX 15000`, renewed every 5 s by a Lua compare-and-pexpire.
- `epoch:shard:{k}` is incremented on every acquire. The checkpoint write and the `XACK` happen in
  one Lua script that checks the epoch first.
- The new owner restores the checkpoint and runs `XAUTOCLAIM` with min-idle 0: holding the lease
  means every pending entry was abandoned.

## Why the fence covers only the checkpoint
Database writes are idempotent and deterministic (ADR 0005), so a zombie repeating them is harmless.
A zombie overwriting a newer checkpoint with older state is not.

## Consequences
- Takeover time has the lease TTL as its floor: measured 12 to 18 s after a kill (B4).
- Worker ids must be unique among live workers. Surplus shards are released down to the fair share
  so a late-starting worker gets work.
- Redis is a single point of failure for ownership (see ADR 0001).
