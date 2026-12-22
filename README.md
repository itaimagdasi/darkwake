# DarkWake

Deterministic, replayable stream processing over public AIS ship-tracking data. It detects
vessels **going dark**, **position spoofing / teleports**, and **ship-to-ship rendezvous**, and
reports measured precision, recall, throughput and crash-recovery behaviour (tables below,
generated from `bench/results`).

![Live map of Danish waters with vessel positions, dark-gap and rendezvous alerts, and the alert list](docs/images/live-map.png)

_Replay of real AIS data from 10 December 2026. Orange marks a vessel going dark, cyan a rendezvous,
magenta a position jump.
The screenshot uses a plain Natural Earth coastline instead of the default basemap._

> **Status:** v1 complete and tested on historical data. A live AIS feed is not built.
> Design: [docs/DESIGN.md](docs/DESIGN.md). Decisions: [docs/adr/](docs/adr/README.md).

## Run the demo (3 commands)

Requires Docker only.

```bash
docker compose up -d --build --wait     # postgres, redis, migrations, trackers, rendezvous, api, ui
docker compose run --rm ingestor        # replay the 5k-row fixture at 100x
# open http://127.0.0.1:8080            # live map; the API is at http://127.0.0.1:8000
```

Replay a bigger file with `REPLAY_FILE=data/replay/x.csv REPLAY_SPEED=max docker compose run --rm ingestor`
(see [Data](#data)). More trackers: `docker compose up -d --scale tracker=3`; shards move by lease.
Start a demo from an empty database: the map clock follows the newest fix stored.
The bundled fixture covers 20 minutes and five vessels, so it shows movement but raises no alerts.
Replay a longer file to see them.

## Architecture

```mermaid
flowchart LR
  CSV[DMA daily CSV] --> ING[ingestor<br/>replay clock, stateless]
  ING -->|crc32 mmsi % K| RAW[(ais.raw:0..K-1<br/>Redis Streams)]
  RAW --> TRK[tracker workers x N<br/>dedupe, reorder, Spoof, Gap]
  TRK --> PG[(PostGIS<br/>positions, anomaly_events)]
  TRK -->|slow samples + watermarks| SLOW[(positions.slow)]
  SLOW --> RDV[rendezvous stage<br/>min watermark, H3 join]
  RDV --> PG
  TRK --> EV[(events)]
  RDV --> EV
  EV --> API[FastAPI<br/>REST + WebSocket]
  PG --> API
  API --> UI[React + MapLibre]
  LEASE[(Redis leases, epochs,<br/>checkpoints)] <--> TRK
```

Five rules decide the trade-offs: event time only; pure detectors in a thin I/O shell;
determinism; at-least-once delivery with idempotent writes; partition by the key the computation
needs (vessel for per-vessel detectors, space for pairs). Rationale in [docs/adr/](docs/adr/README.md).

## Results at a glance

Full tables are under [Benchmarks](#benchmarks) (laptop, Postgres and Redis on the same machine).

- **Detection (B5, seed 42, 6 h replay):** recall 100% on gaps, teleports and rendezvous. Spoof
  confirmation matters: without it teleport precision falls from 100% to 33%.
- **Crash recovery (B4):** 5 of 5 tracker kills leave an empty event-set diff against the clean run.
- **Throughput (B1):** 5.9k, 10.9k and 18.4k entries/s with 1, 2 and 4 trackers.
- **Spatial join (B3):** H3 is about 1,100x faster than the naive join at 20k vessels.

## Development

```bash
uv sync                                   # .venv with Python 3.12 and locked deps
docker compose up -d --wait postgres redis
uv run alembic upgrade head
```

The project has 645 automated tests: 543 unit, 96 integration and 6 UI.

Checks (the same commands CI runs):

```bash
uv run ruff check .
uv run ruff format --check .
uv run mypy
uv run pytest                      # unit tests, no services needed
uv run pytest tests/integration    # needs the compose services and migrations
uv run darkwake eval readme --check
(cd ui && npm ci && npm test)      # UI logic tests
```

## Data

AIS data © [Danish Maritime Authority](https://www.dma.dk/safety-at-sea/navigational-information/ais-data),
free historical downloads. Raw dumps are never committed; fetch and slice them with:

```bash
uv run python -m darkwake.tools.prepare_dma download 2026-12-10      # -> data/raw/ (gitignored)
uv run python -m darkwake.tools.prepare_dma slice --help
```

Source, terms, timezone verification and measured data quirks: [docs/data.md](docs/data.md).
Only the 5k-row test fixture `tests/fixtures/mini.csv` is in the repo.

## Metrics and dashboards

Every service exposes Prometheus metrics: the API on `GET /metrics`, trackers and the rendezvous
stage on `DARKWAKE_METRICS_PORT` (9100 in compose, container network only). An optional profile
adds Prometheus and a provisioned Grafana dashboard:

```bash
docker compose --profile observability up -d     # Prometheus :9090, Grafana :3000 (loopback only)
```

## Benchmarks

The tables below are generated from `bench/results/*.json` by `uv run darkwake eval readme`
(CI runs it with `--check`). Each benchmark is a script in `bench/` that needs the compose
`postgres` and `redis` (they use their own database `darkwake_bench` and Redis db 14):

```bash
uv run python bench/b1_throughput.py --replay data/replay/<replay>.csv
uv run python bench/b2_latency.py    --replay data/replay/<replay>.csv
uv run python bench/b3_spatial_join.py --postgis
uv run python bench/b4_recovery.py   --input data/eval/injected.csv
uv run darkwake eval b5 data/replay/<replay>.csv
uv run darkwake eval readme
```

<!-- bench:start (generated by `darkwake eval readme` from bench/results; do not edit) -->

### B1: throughput vs parallelism (600,000 rows, K = 8 shards)

| Trackers | Entries/s | Speed-up vs 1 | CPU s per 1k entries | Wall (s) |
|---|---|---|---|---|
| 1 | 5,867 | 1.00x | 0.132 | 93.3 |
| 2 | 10,866 | 1.85x | 0.132 | 50.4 |
| 4 | 18,355 | 3.13x | 0.124 | 29.5 |

Ingest (producer alone, pipelined XADD, no pacing): 17,494 to 19,502 rows/s. 16 logical CPUs, Windows AMD64 Intel64 Family 6 Model 186 Stepping 2, GenuineIntel; Postgres and Redis run on the same machine.

**Insert path** (20,000 position rows in batches of 500, same table and database):

| Path | Rows/s |
|---|---|
| Core, one `INSERT ... ON CONFLICT DO NOTHING` executemany (what the tracker uses) | 26,676 |
| ORM `session.add_all` (geometry as a SQL expression, so no batched insert) | 906 |
| Core / ORM | 29x |

### B2: ingest-to-commit latency at a fixed 2,000 msg/s (2 trackers)

| ALLOWED_LATENESS (event time) | p50 | p95 | p99 | Fixes timed | Max lag (entries) | Event time per wall second |
|---|---|---|---|---|---|---|
| 0 s | 39 ms | 124 ms | 180 ms | 61,537 | 178 | 24.4x |
| 10 s | 504 ms | 619 ms | 629 ms | 61,142 | 157 | 24.4x |
| 60 s | 2.43 s | 3.84 s | 3.97 s | 59,050 | 135 | 24.4x |

_Latency = commit time - ingest stamp, for every persisted fix (10 s sampling), so the reorder buffer's wait for the watermark is included. Quantiles are interpolated inside x1.6 histogram buckets. At this offered rate event time runs faster than wall time, so ALLOWED_LATENESS (event time) costs lateness / speedup of wall time._

### B3: spatial join, ms per tick (D = 500 m)

| Vessels | Pairs | Naive O(n²) | H3 (res 7) | Naive / H3 | PostGIS `ST_DWithin` + GiST | PostGIS, no index |
|---|---|---|---|---|---|---|
| 1,000 | 4,767 | 588 ms | 7 ms | 82x | 8 ms | 678 ms |
| 5,000 | 23,436 | 20.50 s | 48 ms | 426x | 37 ms | 11.82 s |
| 20,000 | 94,561 | 316.41 s | 286 ms | 1,108x | 219 ms | n/a |
| 50,000 | 242,979 | n/a | 1.79 s | n/a | n/a | n/a |

_Best of N runs (timeit: noise only adds time); naive is a single run from 5,000 vessels up. PostGIS joins a geography column on the spheroid (a few dozen pairs near 500 m differ from the sphere-based H3 count); no-index arm only to 5,000. PostGIS runs on the same laptop as the benchmark, and the laptop throttles under sustained load, so only the order of magnitude between arms is meaningful._

### B4: crash recovery (5 trials, 400,000 rows, lease TTL 15 s)

Event-set diff against the clean run (3033 events): **empty in every trial**.

| Trial | Killed at | Pending at kill | Shards re-acquired after | Drained after kill | Events missing / extra |
|---|---|---|---|---|---|
| 1 | 47% of the backlog | 3,500 | 12.7 s | 28 s | 0 / 0 |
| 2 | 60% of the backlog | 4,000 | 17.8 s | 29 s | 0 / 0 |
| 3 | 68% of the backlog | 2,000 | 12.4 s | 25 s | 0 / 0 |
| 4 | 62% of the backlog | 4,000 | 17.9 s | 31 s | 0 / 0 |
| 5 | 22% of the backlog | 3,000 | 17.7 s | 40 s | 0 / 0 |

Checkpoint (clean run): 746 written, 279.4 kB each on average, p50 / p95 11 ms / 27 ms.

_Kill = process kill (SIGKILL on Linux, TerminateProcess on Windows) of one of two tracker processes, restarted under a new id; not `docker kill`. takeover_s is kill -> every shard the victim held has a newer epoch; the 15 s lease TTL is its floor. The diff compares the anomaly_events rows and a per-kind fingerprint of positions with the clean run._

### B5: detection quality

| Detector | Recall (injected) | Precision (injected vessels) | Decoys flagged | Latency p50 / p95 (min) | By-design floor (min) |
|---|---|---|---|---|---|
| DARK_GAP | 20/20 (100.0%) | 20/20 (100.0%) | 0/0 (n/a) | 31.0 / 31.0 | 30.0 |
| TELEPORT | 20/20 (100.0%) | 20/20 (100.0%) | 0/20 (0.0%) | 1.1 / 1.5 | 0.0 |
| RENDEZVOUS | 10/10 (100.0%) | 10/12 (83.3%) | 0/10 (0.0%) | 61.5 / 62.0 | 60.0 |

**Ablations** (one flag each; the affected detector's row)

| Detector | Recall (injected) | Precision (injected vessels) | Decoys flagged | Latency p50 / p95 (min) | By-design floor (min) |
|---|---|---|---|---|---|
| TELEPORT, spoof confirmation off | 20/20 (100.0%) | 20/60 (33.3%) | 20/20 (100.0%) | 1.0 / 1.0 | 0.0 |
| RENDEZVOUS, rendezvous hysteresis off | 10/10 (100.0%) | 10/12 (83.3%) | 0/10 (0.0%) | 61.5 / 62.0 | 60.0 |
| coverage mask off | not measured: no coverage mask exists yet (scripts/build_coverage.py, DESIGN 6.2): the flag has nothing to switch, so there is nothing to measure | | | | |

**Disorder** (5% of fixes moved by up to ±30 s, 3% duplicated): event set identical to the ordered run (4376 vs 4376 events).

**Baseline on the clean replay** (alerts per 1,000 vessel-hours; no ground truth, 6212.0 vessel-hours):

| Type | Alerts | per 1,000 vessel-hours |
|---|---|---|
| DARK_GAP | 37 | 5.96 |
| RENDEZVOUS | 4280 | 688.99 |
| TELEPORT | 8 | 1.29 |

<!-- bench:end -->

## Trade-offs and known limits

- **Redis Streams, not Kafka:** one small dependency, but no replication and no native partitions
  ([ADR 0001](docs/adr/0001-redis-streams-over-kafka.md)). K is fixed per dataset; changing it means replay.
- **Failover floor:** takeover waits for the 15 s lease TTL (12 to 18 s measured).
- **Latency vs. completeness:** `ALLOWED_LATENESS` buys correct ordering at the cost of alert latency (B2).
- **Rendezvous precision:** there is no port mask, so quayside and anchorage pairs dominate the clean
  baseline (4,280 alerts, 689 per 1,000 vessel-hours). The 10/12 injected precision is the honest number.
- **Evaluation gaps:** the coverage-mask ablation is not measured (no mask exists), the 30-per-detector
  manual review sample is not labelled, and the hysteresis ablation shows no effect on the injected
  data (targets sit at 200 to 400 m).
- **Benchmark scope:** one laptop; B1 and B4 use the first 600k and 400k rows; B4 kills a process rather
  than running `docker kill`. See the notes under each table.
- **Not built:** live `aisstream.io` adapter, `/stats`, vessel enrichment, horizontal scaling of the
  rendezvous stage, basemap terms check (Carto dark, D9).

## License

[MIT](LICENSE). The AIS data is not covered by this license; see [docs/data.md](docs/data.md).
