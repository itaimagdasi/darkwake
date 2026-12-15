# Architecture decision records

Short records of the decisions that shape DarkWake, each with the alternative that was rejected
and what would change the answer. The full design is [../DESIGN.md](../DESIGN.md).

| ADR | Decision |
|-----|----------|
| [0001](0001-redis-streams-over-kafka.md) | Redis Streams instead of Kafka |
| [0002](0002-static-sharding.md) | K static shard streams instead of one stream and one consumer group |
| [0003](0003-leases-and-epoch-fencing.md) | Redis leases with epoch fencing for shard ownership |
| [0004](0004-event-time-and-watermarks.md) | Event time only, watermarks with bounded lateness |
| [0005](0005-effectively-once.md) | At-least-once delivery plus idempotent writes |
| [0006](0006-rendezvous-as-a-separate-stage.md) | Rendezvous as a separate single-instance stage with an H3 join |
| [0007](0007-other-rejected-alternatives.md) | Celery/RQ, TimescaleDB, ML detectors |
