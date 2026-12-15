# DarkWake — Architecture & Design Spec (v1)

> **Status:** APPROVED (2026-12-15). All decisions in §12 are signed off; implementation follows §11.
> **One-liner:** A deterministic, replayable stream-processing engine that rebuilds vessel tracks from public AIS data and detects *went-dark gaps*, *position spoofing/teleports*, and *ship-to-ship rendezvous*, with measured precision/recall and documented throughput.

---

## 0. Design principles

These five rules decide every trade-off below. They are also the interview answer to "why did you build it this way?"

| # | Principle | What it means in practice |
|---|-----------|---------------------------|
| P1 | **Event time, never wall time** | Detectors only ever see timestamps from the AIS data. Wall-clock time is used for metrics and nothing else. |
| P2 | **Functional core, imperative shell** | Detectors are pure functions: `(state, input) -> (state', events)`. All I/O (Redis, Postgres, sockets) stays in thin shell code. Detectors are unit-tested with no containers. |
| P3 | **Determinism** | The same input file gives a byte-identical set of events. This makes replay, evaluation, benchmarking and crash-recovery testing possible. |
| P4 | **At-least-once delivery + idempotent effects = effectively-once results** | Messages may be delivered twice. Every write is keyed so a duplicate does nothing. |
| P5 | **Partition by the key the computation needs** | Per-vessel detectors are partitioned by MMSI. Pairwise detectors are partitioned by space. Both are first-class stages. |

---

## 1. System context

```
                 ┌───────────────────────────────────────────────────────────┐
  DMA daily CSV ─►  ingestor  ──► ais.raw:{0..K-1}  ──► tracker workers (N)  │
  (primary)      │  (replay clock,  (K shard streams)    per-vessel state,   │
  aisstream.io ──►   stateless)                          Gap + Spoof         │
  (Phase 4)      │                                         │       │         │
                 │                     positions.slow ◄────┘       │         │
                 │                     (+ watermarks)              │         │
                 │                          │                      ▼         │
                 │                          ▼                  PostGIS       │
                 │                    rendezvous worker ────►  (tracks,      │
                 │                    (space-partitioned,      events)       │
                 │                     H3 join)                    ▲         │
                 │                          │                      │         │
                 │                          └──────► events ◄──────┘         │
                 │                                   (stream)                │
                 │                                      │                    │
                 │                               FastAPI api ──REST/WS──► React+MapLibre UI
                 └───────────────────────────────────────────────────────────┘
                   Redis 7.4 (streams, leases, checkpoints)   Prometheus (optional profile)
```

**Services (docker-compose):** `postgres` (PostGIS), `redis`, `ingestor`, `tracker` (scalable, `--scale tracker=N`), `rendezvous`, `api`, `ui`; optional profile `observability` adds `prometheus` + `grafana`.
All Python services ship as **one image** with different entrypoints (`darkwake ingest | track | rendezvous | api`). That gives one Dockerfile and one dependency set.

---

## 2. Data source: DMA historical AIS (primary path)

- **Source:** Danish Maritime Authority daily AIS dumps (`aisdk-YYYY-MM-DD.zip`, one CSV inside, ~600 MB zipped / ~3 GB / ~16 M rows per day). **Verified in Phase 0: URL, terms, timezone (UTC), columns and quirks are documented in [data.md](data.md).**
- **Fields we use:** `Timestamp, Type of mobile, MMSI, Latitude, Longitude, Navigational status, SOG, COG, Heading, IMO, Callsign, Name, Ship type, Length, Data source type`.
- **Text labels → domain enums (adapter rule, decided in slice 1.1):** DMA writes *Navigational status* and *Ship type* as **text** (`"At anchor"`, `"HSC"`, `"Tug"`), not as AIS numeric codes. The adapter maps them into source-agnostic domain enums (`darkwake.domain.models`):
  - **`NavStatus` = the ITU-R M.1371 codes 0–15.** DMA's 16 labels map onto them 1:1, so nothing is lost; a test asserts the mapping is lossless.
  - **`ShipCategory` = a category enum, *not* the ITU number.** ITU ship types are two digits (70–79 = cargo, where the second digit carries the hazard class). DMA keeps only the category, so the second digit is gone at the source. Turning "Cargo" back into 70 would invent precision. The category is what both sources can honestly provide: aisstream.io's numeric code maps *down* to it.
  - Unknown labels map to `NOT_DEFINED` / `UNDEFINED`. Every label seen in a full day has a mapping, and a new label fails a test.
- **Working set (keeps it laptop-sized and reproducible):**
  - **Region:** Danish straits / Skagerrak–Kattegat bounding box. This is a busy chokepoint with real anchorage and bunkering activity off Skagen, so it contains *natural* rendezvous candidates, not only injected ones.
  - **Window:** a 6-hour slice of a single day (config). Full days are millions of rows; benchmarks scale the window up.
  - **Committed test fixture:** `tests/fixtures/mini.csv` (~5k rows, a few vessels, hand-picked), used by unit, integration and CI tests.
- **Prep tool** `python -m darkwake.tools.prepare_dma` (in `src/` so it is type-checked and unit-tested): `download` → `slice` by window/bbox/MMSI → write `data/replay/<name>.csv`. DMA files are **already sorted** (measured: zero backward steps in 16 M rows), so the tool **verifies** order and fails on unsorted input instead of re-sorting in memory. Rows are kept raw: duplicates, base stations and invalid positions included. Lateness and disorder are *injected on purpose* (see §8) instead of being an accident of the file.

---

## 3. Stream topology

### 3.1 Why static sharding (refinement #1)

A single Redis Stream with one consumer group hands entries to whichever consumer asks next. **There is no key affinity**, so two workers could process messages for the same MMSI concurrently, and per-vessel state would race. Kafka solves this with partitions. We reproduce partitions explicitly:

```
shard(mmsi) = crc32(str(mmsi).encode()) % K          # K = SHARD_COUNT, default 8
stream key  = f"ais.raw:{shard}"
```

- **A stable hash is mandatory.** Python's built-in `hash()` of `str`/`bytes` is salted per process (`PYTHONHASHSEED`), so it would route the same vessel differently after a restart. `crc32` is stable, fast and in the stdlib. (Plain `mmsi % K` also works but couples shard balance to MMSI digit distribution.)
- **K is fixed for the lifetime of a dataset.** Changing K requires re-sharding: drain, then replay. This is documented, not automated. K > N (shards > workers) gives room to scale workers without changing K.
- **Each shard has its own consumer group `trackers`.** At any moment **exactly one worker owns a shard** (enforced by a lease, §3.3). So per-shard ordering, and therefore per-vessel ordering, is preserved, and each vessel's state has a single writer.

### 3.2 Streams and message schema

| Stream | Producer | Consumer(s) | Partition key | Purpose |
|--------|----------|-------------|---------------|---------|
| `ais.raw:{k}` | ingestor | tracker (group `trackers`) | `crc32(mmsi) % K` | validated position reports + watermark ticks |
| `positions.slow` | trackers | rendezvous (group `rdv`) | none (single stage in v1) | downsampled slow-vessel samples + per-shard watermarks |
| `events` | trackers, rendezvous | api (plain `XREAD`, fan-out) | none | anomaly open/close notifications for live push |
| `deadletter` | any consumer | human / script | none | poison messages after `MAX_DELIVERIES` |

Each entry has one field `d` = orjson-encoded payload (readable in `redis-cli`), plus a `v` schema version:

```jsonc
// type = "pos"
{"v":1,"type":"pos","mmsi":219000123,"ts":1717243200000,      // event time, epoch ms UTC
 "lat":57.71,"lon":10.59,"sog":11.2,"cog":45.0,"hdg":44,
 "nav":0,"ship":"CARGO","src":"dma","ingest_ms":1734260000123} // ingest_ms only for latency metrics
// type = "wm"  (watermark heartbeat, see 3.4)
{"v":1,"type":"wm","ts":1717243260000}
```

### 3.3 Shard ownership: leases + consumer groups + XAUTOCLAIM

The **lease** decides *who owns a shard*. The **consumer group's PEL** (pending entries list) records *what was in flight*. **XAUTOCLAIM** transfers that in-flight work to the new owner.

```
lease key   lease:shard:{k}  = worker_id     SET NX PX 15000, renewed every 5 s (Lua compare-and-pexpire)
epoch key   epoch:shard:{k}  = INCR on every successful acquire   (fencing token)
```

**Worker loop per owned shard:**

1. **Acquire** the lease (greedy, up to a fair share `ceil(K / live_workers)`, where live workers are counted from `hb:worker:*` heartbeat keys). Read `epoch`.
2. **Restore** the shard state from checkpoint `ckpt:shard:{k}` (§5.2).
3. **Recover in-flight work:** `XAUTOCLAIM ais.raw:{k} trackers <me> 0 0-0` (**min-idle = 0**) until the cursor returns `0-0`, and process those entries first. The lease is the authority: once we hold it, every pending entry is abandoned by definition. An idle threshold of the lease TTL would miss entries delivered shortly before the old owner died, because its lease can expire less than a TTL after that delivery. Entries reported as deleted are counted and skipped.
4. **Steady state:** `XREADGROUP GROUP trackers <me> COUNT 500 BLOCK 1000 STREAMS ais.raw:{k} >`.
5. **Per batch:** run detectors → one Postgres transaction (positions + events, idempotent) → **one Lua script** that checks `epoch == my_epoch`, then writes the checkpoint and `XACK`s the batch. A zombie worker whose lease expired fails the epoch check and cannot overwrite a newer owner's checkpoint.
6. **Poison messages:** before processing reclaimed entries, read their delivery count with `XPENDING`. If count > `MAX_DELIVERIES` (5), copy the entry to `deadletter`, `XACK` it, and increment a metric.
7. **Lease lost** (renewal fails) → stop the shard immediately and drop its in-memory state.

**Why the fence covers only the checkpoint:** the DB writes are idempotent and deterministic (P3, P4). A zombie that writes the same rows a second time is harmless. A zombie that overwrites the checkpoint with *older* state is not.

**Fair-share release (slice 3.1):** a worker also *gives back* shards above its fair share (highest shard numbers first, between batches, when every delivered entry is acked). Without it the first worker to start would keep all K shards and a later one would never get any. A restart under the same worker id may re-acquire its own lease at once; the epoch bump still fences the old incarnation, so worker ids must be unique among live workers.

**Phase 1 simplification:** one tracker owns all K shards statically, with no leases. Leases and takeover arrive in Phase 3 as their own slice.

**Trimming:** `MAXLEN` trimming is **not** used, because it silently deletes entries that were never consumed. A janitor task runs `XTRIM ais.raw:{k} MINID <min(oldest pending id, last-delivered-id)>` so only fully acknowledged history is removed.

**Backpressure:** the ingestor polls `XINFO GROUPS` → `lag` for each shard and pauses when any shard's lag exceeds `MAX_LAG` (e.g. 50k). This bounds Redis memory without dropping data.

### 3.4 Watermarks and the idle-shard problem

- **Shard watermark** `W_k = max_event_ts_seen_k − ALLOWED_LATENESS` (default 60 s).
- Event-time timers (gap deadlines, rendezvous ticks) fire only when the watermark passes them.
- **Idle-shard problem:** a shard with no traffic would freeze its watermark, and with it every downstream min-watermark. The ingestor therefore appends a `wm` heartbeat to **every** shard once per `watermark_interval_ms` of event time (default 5 s).
- **Global watermark for the rendezvous stage:** each tracker forwards `{"type":"wm","shard":k,"ts":W_k}` into `positions.slow`. The rendezvous stage uses `W_global = min_k W_k`.

### 3.5 Ingestor (stateless)

- Streams the CSV row by row (`csv` module, no pandas) → Pydantic `RawAisRow` → normalise → `PositionReport`.
- **Rejects:**
  - lat/lon out of range, including the AIS "not available" values 91/181;
  - MMSIs that are not 9 digits or whose MID prefix is outside 201–775;
  - base stations / AtoN (`Type of mobile`);
  - SOG ≥ 102.3 (the "not available" value).

  Rejections are counted by reason in metrics.
- **Replay clock:** `--speed 10|100|max`. The ingestor sleeps so that `(event_ts − t0) / speed ≈ wall_elapsed`. `max` means no sleeping, used for benchmarks.
- **Dedupe does not happen here.** It belongs in the tracker, which already has per-vessel single-writer state. That keeps the ingestor stateless and horizontally trivial.
- **Pipelining:** XADDs are batched per shard (redis-py pipeline, 200 entries).

---

## 4. Tracker worker (per-vessel pipeline)

For each `pos` message, in shard order:

```
pos ──► dedupe ──► reorder buffer ──(released in event-time order as watermark advances)──►
        Spoof detector ──► (accepted fix) ──► Gap detector ──► track sink (positions table)
                                         └──► slow-sample emitter ──► positions.slow
wm  ──► advance W_k ──► release reorder buffers ──► fire gap deadlines ──► forward wm
```

- **Dedupe:** per vessel, keep the last 32 timestamps (FIFO, `dedupe_window`) with a *fingerprint* of the fix they carried. DMA has many duplicates because several base stations hear the same transmission (38% of rows). A second fix for a `(mmsi, ts)` is classified as `DUPLICATE` (identical), `VARIANT` (same ~1 m cell, another field differs: 1,544 in 600 k real rows) or `CONFLICTING` (other position: 1,884, a spoof/identity signal, counted separately).
  - **Which copy survives is decided by content, not arrival** (P3): the smallest fingerprint wins, and the reorder buffer swaps the held fix if a smaller copy arrives before release. "First wins" was the first design and failed the §8 shuffle test: measured on the first 600 k rows of the 6 h replay, a 5% shuffle changed the surviving fix for 26 of 1,073 vessels.
  - The guarantee holds for disorder strictly under `ALLOWED_LATENESS`. A copy arriving after its sibling was released is counted and dropped; no buffer can reconcile that.
- **Reorder buffer:** **one min-heap per shard** (not per vessel), keyed `(ts, mmsi, seq)`. The watermark is per shard, so "release everything ≤ W_k" is a pop-while on one heap, O(log n); per-vessel heaps would need a scan over all vessels at every watermark step. A fix is **late** when its vessel already had a fix released at the same or a later time (judged per vessel, not against W_k, because that is what detector ordering needs). Late fixes are counted and dropped from detection but still stored in `positions` (`kind='LATE'`). The cost of waiting for late data is alert latency (`ALLOWED_LATENESS`). This trade-off is configurable and benchmarked.
- **Per message, not per batch:** the watermark moves and the buffer releases inside each message's handler, so output depends only on the message sequence, never on how reads were chunked (P3). A finite input (replay, tests) ends with `drain()`; a live system never calls it, and no "end of time" watermark is ever written to a stream.
- **Heartbeats:** the ingestor emits `wm` to every shard whenever event time enters a new `watermark_interval_ms` bucket (default 5 s: measured +9.4% stream entries at 1 s on the 6 h replay, about 2% at 5 s; far below the 60 s lateness and 30 min gap windows). They are event-driven, not timer-driven: a hole in the input produces one heartbeat when it ends, not one per missed second.
- **Vessel state** (in memory, checkpointed per shard): last accepted fix, a short fix history (for spoof confirmation), an EWMA of the reporting interval, a `track_established` flag (≥ 10 fixes within 1 h), an open gap (if any), and static data (ship type, name).
- **Deadline heap (per shard):** `(gap_deadline_ts, mmsi, version)` with lazy deletion. A new fix bumps `version`, invalidating the old deadline in O(1) instead of removing it from the middle of the heap.

---

## 5. Data model

### 5.1 PostGIS schema (Alembic-managed)

```sql
CREATE TABLE vessels (
  mmsi          integer PRIMARY KEY,
  imo           integer,
  name          text,
  callsign      text,
  ship_type     smallint,
  length_m      real,
  first_seen    timestamptz NOT NULL,
  last_seen     timestamptz NOT NULL
);

CREATE TYPE position_kind AS ENUM ('SAMPLED', 'ANCHOR', 'LATE', 'GLITCH');

CREATE TABLE positions (                 -- 10 s samples + every event-anchor fix (see D5)
  mmsi          integer      NOT NULL,
  ts            timestamptz  NOT NULL,
  geom          geography(Point, 4326) NOT NULL,
  sog           real, cog real, heading smallint, nav_status smallint,
  kind          position_kind NOT NULL,  -- SAMPLED | ANCHOR | LATE | GLITCH (why it was stored, see D5)
  PRIMARY KEY (mmsi, ts)                 -- idempotency: INSERT ... ON CONFLICT DO NOTHING
);
CREATE INDEX positions_geom_gix ON positions USING GIST (geom);
CREATE INDEX positions_ts_brin  ON positions USING BRIN (ts);     -- ts is append-mostly → BRIN is tiny

CREATE TYPE anomaly_type   AS ENUM ('DARK_GAP', 'TELEPORT', 'RENDEZVOUS');
CREATE TYPE anomaly_status AS ENUM ('OPEN', 'CLOSED');

CREATE TABLE anomaly_events (
  id               uuid PRIMARY KEY,                 -- uuid5(namespace, event_key): deterministic
  event_key        text UNIQUE NOT NULL,             -- e.g. 'DARK_GAP:219000123:1717243200000'
  type             anomaly_type   NOT NULL,
  status           anomaly_status NOT NULL,
  mmsi             integer NOT NULL,
  other_mmsi       integer,                          -- RENDEZVOUS only (mmsi < other_mmsi)
  start_ts         timestamptz NOT NULL,
  end_ts           timestamptz,
  geom             geography(Geometry, 4326) NOT NULL, -- point, or the gap's line from→to
  h3_cell          text,
  score            real NOT NULL,                    -- 0..1, detector-specific
  details          jsonb NOT NULL,                   -- distances, speeds, thresholds used
  detector_version text NOT NULL,
  updated_at       timestamptz NOT NULL DEFAULT now()
);
CREATE INDEX anomaly_events_geom_gix ON anomaly_events USING GIST (geom);
CREATE INDEX anomaly_events_type_start ON anomaly_events (type, start_ts DESC);
```

- **Event idempotency:** `event_key` is derived from data only (P3): type + MMSI(s) + event-time start. OPEN is written with `INSERT ... ON CONFLICT (event_key) DO NOTHING`. CLOSE is written with `UPDATE ... SET status='CLOSED', end_ts=... WHERE event_key=... AND status='OPEN'`. Replays and redeliveries converge to the same rows.
- **ORM on the cold path, Core on the hot path:** the API uses SQLAlchemy 2.0 ORM/async for readability. Tracker bulk inserts use SQLAlchemy Core `insert().on_conflict_do_nothing()` with executemany over asyncpg. The difference is measured in B1 (§9).
- **Downsampling `positions` (D5, approved):** this is a **persistence policy only. It runs after the detectors, never before.**
  1. **Every valid fix passes through dedupe → reorder → Spoof → Gap.** The track sink receives fixes only *after* detection, so the downsampler cannot change what a detector sees, including the Spoof 1-fix lookahead.
  2. **Sampled fixes:** for each vessel, the first released fix in each 10 s event-time bucket (`floor(ts / 10 s)`) is persisted. The last persisted bucket is part of vessel state and is checkpointed, so the choice is deterministic across replays and recovery.
  3. **Anchor fixes, always persisted:** every fix that an event references is written *in the same transaction as the event*, whatever its bucket:
     - Spoof: p1, p2, p3 for TELEPORT. A GLITCH outlier is also kept, flagged, as evidence.
     - Gap: the last-seen fix (still held in vessel state when the deadline fires) and the reappearance fix.
     - Rendezvous: each vessel's sample at OPEN and at CLOSE, written by the rendezvous stage.
  4. **Late fixes** (`kind='LATE'`) are persisted regardless of bucket. They are rare and useful for diagnosing disorder.
  5. All writes are `ON CONFLICT (mmsi, ts) DO NOTHING`. A fix that is both sampled and an anchor is stored once, and writing anchors after the fact is idempotent.
  6. A `kind` column (`SAMPLED | ANCHOR | LATE | GLITCH`) records *why* each row was stored. This makes the rule visible in the data and testable: an e2e test asserts that every event's anchor fixes exist in `positions`.

  The trade-off is storage/DB throughput against track fidelity in the UI. Measure DB size in Phase 1.

### 5.2 Redis keys

| Key | Type | Content |
|-----|------|---------|
| `ais.raw:{k}`, `positions.slow`, `events`, `deadletter` | stream | see §3.2 |
| `lease:shard:{k}` / `epoch:shard:{k}` | string / int | ownership + fencing token |
| `ckpt:shard:{k}` | string (msgpack, zstd optional) | `{epoch, last_acked_id, W_k, vessels{...}, deadline_heap}` |
| `ckpt:rdv` | string | rendezvous stage state |
| `hb:worker:{id}` | string, PX 15000 | liveness heartbeat (used for fair share + `/health`) |

**Checkpoint cadence:** every batch (the default batch is ≤ 500 messages). If checkpoint size or time becomes a bottleneck, switch to every N batches and accept more reprocessing on recovery. Both options are deterministic, so correctness does not change, only recovery time. Measured in B4.

**Crash-window analysis:** these are the cases you should be able to walk an interviewer through.

| Crash point | What happens on recovery | Result |
|-------------|--------------------------|--------|
| Before DB commit | Batch still pending → reclaimed → reprocessed from the old checkpoint | Correct |
| After DB commit, before Lua ack+ckpt | Batch reprocessed → identical rows/events → `ON CONFLICT` no-op | Correct (idempotent) |
| After Lua ack+ckpt | Nothing pending; state = checkpoint | Correct |
| Zombie after lease loss | Its Lua ack+ckpt fails on epoch mismatch; its DB writes are identical duplicates | Correct (fenced) |

---

## 6. Detector specs (v1: Gap, Spoof, Rendezvous)

All thresholds live in `config.py` (pydantic-settings, env-overridable) and are recorded in each event's `details` together with `detector_version`, so a later evaluation can say exactly which configuration produced an alert.

### 6.1 Spoof detector: impossible speed / teleport

**Signal:** implied speed between consecutive released fixes, `v = haversine(p1, p2) / (t2 − t1)`.

**Jump candidate** when *all* of the following hold:
- `d > D_MIN_JUMP` (1 km). This guards against tiny `dt` turning GPS noise into a huge speed.
- `v > V_MAX(ship_type)`: 50 kn by default, 70 kn for `ShipCategory.HSC`.
- `t2 > t1` (`dt == 0` is handled by dedupe).

**Confirmation, with one fix of lookahead** (the key design idea):

| Next fix p3 is plausible from… | Classification | Action |
|---|---|---|
| p1 (vessel never left) | `GLITCH`: single outlier | drop p2 from the track, increment `spoof_glitch_total`, **no alert** |
| p2 (vessel stays at the new location) | `TELEPORT` confirmed | emit `TELEPORT` (CLOSED, instantaneous) with from/to, jump km, implied kn |
| neither | stay in the candidate state, up to 3 fixes, then resolve as TELEPORT | — |

- **Trade-off:** confirmation adds one reporting interval of latency (seconds when underway) but removes the dominant false-positive class, single-point GPS glitches. Measured in the evaluation (§8): precision with and without confirmation.
- **Interaction with gaps:** a 3-hour gap followed by a 100 km displacement implies about 18 kn, which is plausible, so no teleport. Gap + impossible displacement → both detectors fire. No special-casing is needed because each detector only looks at its own signal.
- **v1.1 (not built):** `IDENTITY_CONFLICT`, two physical vessels sharing an MMSI. It shows up as fixes alternating between two consistent clusters and is detectable from the same history buffer.
- **Score:** `min(1, v / (3 · V_MAX))`.

### 6.2 Gap detector: went dark

**Eligibility at the last fix** (all must hold). Each rule removes a known false-positive class:

| Rule | Removes |
|------|---------|
| `track_established` (≥ 10 fixes in the last hour) | vessels briefly at the edge of reception |
| `SOG ≥ 2 kn` and nav status ∉ {`AT_ANCHOR` (1), `MOORED` (5)} | anchored/moored ships that legitimately report every 3 min |
| last fix in an H3 res-6 cell with `coverage ≥ COVERAGE_MIN` | ships sailing out of terrestrial AIS range (~40 nm offshore) |
| last fix > `EDGE_MARGIN_KM` (10 km) from the replay bbox edge | ships that simply left our filtered region (a trap created by our own bbox filter) |

- **Open:** when the shard watermark passes `last_ts + T_GAP` (default 30 min, so about 18 s of wall time at 100×), emit `DARK_GAP / OPEN` at the last known position. This is driven by the deadline heap, because *no message arrives* to trigger it.
- **Close:** on the vessel's next accepted fix. `UPDATE` to CLOSED with `end_ts`, `duration_min`, `displacement_km`, `implied_kn`, and `geom` = a line from the last-seen to the reappearance point.
- **Coverage mask:** `scripts/build_coverage.py` counts distinct vessels per H3 res-6 cell **from a different day** than the evaluation day, to avoid the circularity of judging coverage with the data under test. The output is `data/coverage.parquet`, loaded at worker start.
- **Score:** `min(1, duration / (4 · T_GAP)) · coverage_confidence`.

### 6.3 Rendezvous detector: H3 spatial-temporal join (separate stage)

**Why it needs its own stage (P5):** vessels A and B usually hash to *different* shards, so no tracker can see the pair. Trackers therefore **repartition** the relevant subset into `positions.slow` (the same idea as a Kafka Streams repartition topic), and a stage keyed by *space* does the join.

**Slow-sample emission (tracker side):** at most 1 sample per vessel per 60 s of event time, when `SOG ≤ 3 kn`. Tugs, pilots, SAR and port tenders (`ShipCategory` `TUG`, `PILOT`, `SAR`, `PORT_TENDER`) are excluded: they legitimately stay alongside other ships.

**Rendezvous stage:**

1. Keep `latest[mmsi] = sample` and drop samples older than `STALE` (5 min event time).
2. On every **tick** (each 60 s boundary crossed by `W_global`), build an index from the current snapshot:
   - `cell = h3.latlng_to_cell(lat, lon, RES)` → `dict[cell, list[mmsi]]`;
   - candidates = vessels in `grid_disk(cell, 1)`;
   - exact `haversine ≤ D` (500 m) filter;
   - pairs normalised as `(min, max)` and **sorted** before processing (P3).
3. **Choosing `RES`:** the cell inner radius must be ≥ `D`, so any pair within `D` lands in the same or an adjacent cell. H3 average edge lengths are about 1.41 km (res 7) and 0.53 km (res 8). Res 8's inner radius (~0.46 km) is below 500 m, so **res 7** is the choice. Measured (Slice 3.2, 300 seeded clusters of 40 vessels within 0.6 km): res 8 misses pairs in about 0.3% of trials (1 of 300) and res 9 in every trial; res 7 never does. Average edge length is not minimum edge length, so this is enforced by a **property-based test** (Hypothesis): the H3 join must return exactly the same pair set as brute force on random clustered points.
4. **Pair state machine, with hysteresis:**
   ```
   (none) ──within D──► CANDIDATE ──continuous ≥ T_MIN (60 min)──► OPEN ──► emit RENDEZVOUS/OPEN
   CANDIDATE ──apart > 1 tick──► (none)
   OPEN ──distance > 1.5·D for ≥ 2 ticks, or either vessel stale > 10 min──► CLOSED ──► emit CLOSE
   ```
   Hysteresis (enter at D, leave at 1.5·D) stops two ships drifting around ~500 m from producing OPEN/CLOSE flapping.
5. **Port exclusion:** cells where > `PORT_FRAC` of samples have nav status *moored* (computed by the same coverage script) are ineligible. Two ships moored at the same quay are not a rendezvous.
6. **Complexity:** O(n·k) per tick (k = average neighbours in 7 cells) versus O(n²) brute force. The benchmark is B3.

**Scale-out path (documented, not built):** shard the stage by H3 parent cell (e.g. res 4). Vessels within `D` of a parent boundary are duplicated into the neighbour shard (a *halo*), and a pair is owned by the shard holding `min(cell_a, cell_b)`, which prevents double reporting. Good interview material; out of scope for v1.

---

## 7. API & UI

### 7.1 FastAPI (read-only in v1)

| Method | Path | Notes |
|--------|------|-------|
| GET | `/vessels?bbox=minLon,minLat,maxLon,maxLat` | latest position per vessel in the bbox (the UI polls every 2 s) |
| GET | `/vessels/{mmsi}/track?from=&to=` | GeoJSON LineString, `ST_Simplify` for long ranges |
| GET | `/events?type=&status=&bbox=&from=&to=&limit=&cursor=` | **keyset pagination** on `(start_ts, id)`, not OFFSET |
| GET | `/events/{id}` | full `details` + related vessel tracks |
| GET | `/stats` | per-shard lag, watermarks, event counts |
| WS | `/ws/events` | on connect: last 50 events from the DB, then live from the `events` stream |
| GET | `/health/live`, `/health/ready`, `/metrics` | ready = DB + Redis ping, migrations at head, ≥ 1 fresh tracker heartbeat |

**WebSocket fan-out:** one background task in the API process runs `XREAD BLOCK` on `events` and pushes into a **bounded per-client `asyncio.Queue` (100)**. A full queue means a slow client, which gets disconnected with close code 1013 rather than stalling everyone. This is the backpressure talking point for the API layer. Response models are Pydantic, and OpenAPI docs are served automatically.

### 7.2 UI (ultra-thin, refinement #2)

- Vite + React + TypeScript + `maplibre-gl`, **one screen**, dark basemap (tile provider to be decided in §12).
- **Layers:** vessel dots (grey; red if an OPEN anomaly involves them), the selected vessel's track line, anomaly markers by type, and rendezvous H3 hexagon (boundary GeoJSON comes from the API, so the UI has no H3 dependency).
- **Right-hand panel:** live alert feed from the WebSocket; clicking an alert flies to it and loads tracks.
- **Header:** replay clock (event time), speed, events/min.
- **Explicitly not included:** routing, auth, settings pages, state libraries. Target: under ~400 lines of TS. Success criterion: a 15-second GIF showing the replay at 100×, a ship going dark, the alert appearing in the feed, a click, and the track with its gap line.

---

## 8. Evaluation methodology (precision / recall)

**The honest-evaluation problem:** real data contains *real* anomalies with no labels. If we count every alert that doesn't match an injected anomaly as a false positive, precision is understated. If we ignore them, precision is meaningless. So we report two separate things:

1. **Baseline run on clean data.** Count alerts per detector per 1,000 vessel-hours, and **manually review a random sample of 30 per detector**, labelling each plausible-real / artifact. This gives an estimated false-alarm rate.
2. **Injected run.** `darkwake eval inject --seed 42` transforms the clean replay and writes `ground_truth.json`:
   - **Gaps:** delete all fixes of an eligible, moving vessel for Δ ∈ [35, 180] min.
   - **Teleports:** offset all fixes after `t` by 20–200 km. **Glitch decoys:** single-fix outliers that must *not* be flagged (these test the confirmation logic).
   - **Rendezvous:** synthesise vessel B (MMSI from a reserved fake range) that approaches a slow vessel A, stays within 200–400 m for 70–180 min, then departs. **Near-miss decoys:** approaches that last < T_MIN, or that stay at 700 m.
   - **Disorder (stress, not anomalies):** shuffle 5% of fixes within ±30 s and duplicate 3%. The event set must be identical to the unshuffled run, which proves the reorder buffer and dedupe work.
3. **Scorer** `darkwake eval score`: a prediction matches truth when the type and MMSI(s) are equal and the event-time intervals overlap (start tolerance ±5 min). Output per detector: **recall on injected**, **precision on injected** (alerts on injected/decoy vessels only), **decoy false-positive rate**, and **detection latency** (event-time delay from anomaly start to alert).
4. **Ablations** (one-line config flags, cheap and very interview-friendly): spoof confirmation on/off, coverage mask on/off, hysteresis on/off.

---

## 9. Benchmarks (README tables)

All runs use `--speed max` on a fixed dataset and seed. Hardware is reported. Each benchmark is a script in `bench/` that writes JSON to `bench/results/`, and the README renders from those files.

| ID | Question | Method | Reported |
|----|----------|--------|----------|
| B1 | Throughput vs. parallelism | 6 h replay, K = 8, N ∈ {1, 2, 4} trackers | msgs/s (ingest, processed), CPU per worker; ORM vs Core insert |
| B2 | End-to-end latency | Fixed open-loop input rate (e.g. 2k msg/s), `now − ingest_ms` at event emission | p50/p95/p99 ms; effect of `ALLOWED_LATENESS` |
| B3 | Spatial join | Synthetic clustered vessels, n ∈ {1k, 5k, 20k, 50k} | ms/tick: naive O(n²), H3 bucket, PostGIS `ST_DWithin` (with/without GiST) |
| B4 | Crash recovery | `docker kill` a tracker at a random point, 5 trials | time to resume; **event set diff vs. clean run must be empty**; checkpoint size/latency |
| B5 | Detection quality | §8 | precision/recall/latency table + ablations |

---

## 10. Repository layout

```
darkwake/
├── pyproject.toml              # uv-managed; ruff, mypy (strict), pytest config
├── uv.lock
├── docker-compose.yml          # + profile "observability"
├── Dockerfile                  # multi-stage, single image, non-root user
├── alembic.ini · migrations/   # Alembic (not ./alembic: it would shadow the alembic package)
├── .github/workflows/ci.yml
├── scripts/                    # one-off scripts (build_coverage.py)
├── src/darkwake/
│   ├── config.py               # pydantic-settings: every threshold & knob
│   ├── cli.py                  # entrypoints: ingest | track | rendezvous | api | eval
│   ├── observability/          # logging.py (structlog JSON), metrics.py (prometheus)
│   ├── domain/                 # PURE: models.py, geo.py (haversine), events.py, time.py
│   ├── detectors/              # PURE: spoof.py, gap.py, rendezvous.py, spatial_index.py
│   ├── tracking/               # PURE: dedupe.py, reorder.py, vessel_state.py, deadlines.py
│   ├── stream/                 # SHELL: sharding.py, codec.py, producer.py, consumer.py,
│   │                           #        lease.py, checkpoint.py (+ lua/ scripts), janitor.py
│   ├── ingest/                 # SHELL: dma_csv.py, replay_clock.py, aisstream.py (Phase 4)
│   ├── services/               # SHELL wiring: tracker.py, rendezvous.py
│   ├── db/                     # tables.py, repo.py, session.py
│   ├── api/                    # app.py, routes/, ws.py, schemas.py
│   ├── eval/                   # inject.py, score.py
│   └── tools/                  # prepare_dma.py (download + slice DMA dumps)
├── tests/
│   ├── unit/                   # pure modules; table-driven + Hypothesis
│   ├── integration/            # against the docker compose services (same as CI)
│   ├── e2e/                    # fixture replay through the full pipeline
│   └── fixtures/mini.csv
├── bench/                      # b1..b5 scripts + results/*.json
├── ui/                         # Vite React TS, single screen
└── docs/
    ├── DESIGN.md               # this file
    └── adr/                    # 0001-redis-streams-over-kafka.md, 0002-static-sharding.md, ...
```

The `domain/`, `detectors/` and `tracking/` packages **must not import** from `stream/`, `db/` or `api/`. This is enforced with an import-linter contract in CI, so P2 is checked mechanically, not just stated.

### Tooling & CI

- Python 3.12, **uv** for dependencies, **ruff** (lint + format), **mypy --strict** on `src/`, **pytest** + `pytest-asyncio` + Hypothesis, `pytest-cov`. Integration tests run against the **docker compose services** (D11).
- **`ci.yml` jobs:**
  1. `lint` (ruff check, ruff format --check, import-linter)
  2. `typecheck` (mypy)
  3. `unit` (fast, no Docker)
  4. `integration` (`docker compose up --wait postgres redis` → `alembic upgrade head` → `pytest tests/integration`)
  5. `e2e` (compose up, replay the fixture with injected anomalies, assert recall == 1.0 on the fixture and an empty diff vs. golden events)
  6. `docker build`
- **Golden-file test:** `tests/e2e/golden_events.json` is the expected event set for `mini.csv`. Any detector behaviour change shows up as a reviewed diff in the PR.

---

## 11. Phased build plan: vertical slices

Each slice ends in something **runnable and tested**. "Own it" lists what you should be able to explain at a whiteboard before moving on.

### Phase 0 · Foundations (2–3 days)
| Slice | Deliverable | Done when | Own it |
|-------|-------------|-----------|--------|
| 0.1 | Repo, uv, ruff, mypy, pytest, CI with one trivial test | CI green on a PR | why strict typing; CI job graph |
| 0.2 | Compose with Postgres+PostGIS + Redis; Alembic baseline migration | `docker compose up` healthy; `alembic upgrade head` | healthchecks, `depends_on: condition` |
| 0.3 | `prepare_dma.py`; verify DMA columns/timezone/licence; commit `mini.csv` | fixture committed, data notes in `docs/data.md` | what AIS is; class A vs B; why data is dirty |

### Phase 1 · Walking skeleton (week 1): CSV → Redis → worker → PostGIS → API
| Slice | Deliverable | Done when | Own it |
|-------|-------------|-----------|--------|
| 1.1 ✅ | `dma_csv.py` + Pydantic models + reject reasons | table-driven unit tests incl. 91/181 (and the real lat 91 / lon 0), bad MMSI | Pydantic v2 validation, streaming parse |
| 1.2 ✅ | `sharding.py` + producer (pipelined XADD to K streams) + replay clock | unit test: stable shard across processes; speed test | stable hashing, pipelining |
| 1.3 ✅ | Single tracker over all K shards: XREADGROUP → bulk insert → XACK after commit | integration test: fixture → exact row count; **run twice → same count** | at-least-once, idempotency, ack ordering |
| 1.4 ✅ | API `/vessels/{mmsi}/track`, `/health/*`; structlog JSON | curl returns GeoJSON; logs carry `shard`, `mmsi` | async sessions, readiness vs liveness |
| 1.5 ✅ | All services in compose from one image | `docker compose up` → track visible via curl | multi-stage builds, non-root |

> **Where the container stack stands after 1.5:** done. One `Dockerfile` (two stages: a uv builder, a slim runtime with only the virtualenv, uid 10001, no uv/pip/compiler) serves `migrate` (one-shot `alembic upgrade head`), `tracker` (`--scale tracker=N`), `rendezvous` and `api` (readiness healthcheck, published on 127.0.0.1 only); `ingestor` sits behind the `replay` profile and mounts `REPLAY_FILE` (default `tests/fixtures/mini.csv`). Services wait on `migrate` with `service_completed_successfully`. `.dockerignore` keeps `data/` (>1 GB) out of the build context. The `ui` service arrives with 3.5. CI gets a `stack` job. Caveat: the integration tests flush Redis and Postgres, so do not run them against a stack that has trackers running.

### Phase 2 · Per-vessel detection (week 2)
| Slice | Deliverable | Done when | Own it |
|-------|-------------|-----------|--------|
| 2.1 ✅ | Dedupe + reorder buffer + watermarks + `wm` heartbeats | Hypothesis: shuffled input → sorted release; idle shard advances | event vs processing time, watermarks |
| 2.2 | Spoof detector (pure) with confirmation | table tests: glitch ≠ teleport, HSC threshold | false-positive control, lookahead trade-off |
| 2.3 | `anomaly_events` + deterministic `event_key` + `events` stream | duplicate delivery → one row | idempotency keys, uuid5 |
| 2.4 | Gap detector + deadline heap (lazy deletion) + coverage/edge rules | unit: open fires on watermark, close computes displacement | heaps, timers without messages |
| 2.5 | Checkpoint + XACK in one Lua script; restart restores state | integration: kill/restart single worker → identical events | crash windows table (§5.2) |
| 2.6 | **D5 persistence policy** (§5.1): migration adding `position_kind` + `positions.kind`; 10 s per-vessel sampling *after* detection, last persisted bucket in checkpointed vessel state; anchors (gap last-seen/reappearance, TELEPORT p1/p2/p3) always written with their event; `GLITCH` and `LATE` rows flagged | e2e: every event's anchor fixes exist in `positions`; sampled row count deterministic across replay and kill/restart | persistence policy vs. detection, storage vs. fidelity |

> **Where D5 stands after 2.6:** done. `positions.kind` (`SAMPLED | ANCHOR | LATE | GLITCH`) records why each row was stored. Sampling runs after the detectors, its last bucket per vessel is in the checkpoint (snapshot v2), and anchors are written in the same transaction as their event. Notes: a fix that is both sampled and an anchor keeps the *first* reason (anchors are emitted before sampling, so the event's fixes read `ANCHOR`); `GLITCH` rows are excluded from `GET /vessels/{mmsi}/track`; fixes left unresolved at end of input are still counted, not stored; re-ingesting an already-processed input beyond dedupe's memory comes back as `LATE` rows (rule 4), the only rows such a re-run can add. Rendezvous anchors (rule 3, last bullet) arrive with the rendezvous stage in 3.3.

> **Where B3 stands after 3.2:** `bench/b3_spatial_join.py` compares naive and H3 (res 7, D = 500 m): 6.4 ms vs 277 ms at 1k, 170 ms vs 315 s at 20k (about 1,850×), H3 576 ms at 50k (naive skipped). The PostGIS `ST_DWithin` arm arrived in 4.2.

> **Where the rendezvous stage stands after 3.3:** done. Trackers forward accepted fixes with SOG <= 3 kn (1 per vessel per 60 s, tugs/pilots/SAR/tenders excluded) to `positions.slow`, followed by each shard's moved `W_k`; the stage (`darkwake rendezvous`, group `rdv`, `ckpt:rdv`, fenced by `epoch:rdv`) runs ticks only up to `min_k W_k`, once all K shards have reported. Pair state machine: CANDIDATE (dropped after 2 ticks absent) -> OPEN at 60 min -> CLOSE after 2 ticks beyond 1.5 D or 10 min of silence. `start_ts` = first tick of the run; `end_ts` = last tick both fresh samples were within 1.5 D; score = `min(1, duration / (4 * T_MIN))` (the design left it open). Anchors are written with each event. Not built: the port mask data (the `PortMask` hook exists, default none), trimming of `positions.slow`. Known hole: a fix held by Spoof reaches the stage after the watermark that passed it (counted as `late_samples`). Snapshot is now v3: older checkpoints are refused (replay). The full 6 h measurement is left to Phase 4.

> **Where the live feed stands after 3.4:** done. `GET /events` filters by type, status, bbox and `[from, to)` and pages on `(start_ts DESC, id DESC)` with an opaque cursor (checked: the keyset predicate is answered from `anomaly_events_start_id`, no sort). `/ws/events` sends the latest `ws_snapshot_size` (50) events from Postgres oldest first (`op: "snapshot"`), then live `open`/`close` frames. One feed task per API process reads `events` with plain `XREAD` from the newest id and drops repeated `(id, op)` notices; the hub gives each client a bounded queue (`ws_queue_size`, 100), and `publish` never waits: a client whose queue is full is dropped. Delivery is at-least-once, clients upsert by `id`. The handler subscribes *before* reading the snapshot and skips queued frames the snapshot already covers, so a view never rolls back. Not built: `/events/{id}`, `/vessels`, `/stats`. Caveat: a client that has stopped reading entirely sees the connection torn down (1006), not 1013, because a close frame cannot follow a half-written frame; one that is merely slow gets 1013. New dependency: `websockets` (uvicorn has no WebSocket backend without it).


> **Where the UI stands after 3.5:** done. `ui/` is Vite + React + TypeScript + `maplibre-gl` (v6; the bundler must hand it a worker URL), one screen, no state library, served by unprivileged nginx in the `ui` compose service (`http://127.0.0.1:8080`), which also proxies `/api/*` (WebSocket included) to the API, so the browser needs no CORS and no API URL. Header: replay clock (newest fix's event time), speed (event-seconds per wall-second between polls) and alerts/min (live `open` frames in the last minute, wall time). Map: grey vessel dots polled every 2 s from the new `GET /vessels?bbox=` (red while an OPEN event involves them), anomaly markers by type, and on selection the event's geometry, the H3 hexagon and both vessels' tracks, from the new `GET /events/{id}`. The hexagon boundary is computed server-side (`spatial_index.cell_boundary`, the stage's own resolution 7), so the UI has no H3 dependency. `/vessels` treats "now" as the newest fix in the table, not the wall clock, and shows vessels whose last fix is within `vessels_window_s` (900 s) of it; migration 0005 adds a btree on `positions(ts)` so `max(ts)` is an index probe. Basemap: Carto dark-matter style (no key; terms to be confirmed, D9), falling back to a plain dark background offline. Not built: `/stats` (the header derives its numbers client-side), related tracks inside `/events/{id}`. Caveat: the replay clock is the newest fix in the database, so on a database that already holds later data from an earlier run it does not move; start a demo from an empty one.

> **Where evaluation stands after 4.1:** done. `darkwake eval inject|run|score|b5|table` (`src/darkwake/eval/`) plants gaps, teleports, glitch decoys and synthetic rendezvous vessels (plus short-stay and 700 m decoys) in a clean replay, runs the engine in-process (no Redis/Postgres; same pure core, cross-checked against the scenarios the integration tests assert), and scores it. `bench/results/b5.json` holds the numbers (seed 42, 6 h replay, ~13 min on a laptop, ~13k positions/s); `darkwake eval table` renders them. Measured: recall 100 % on all three detectors; confirmation off takes TELEPORT precision from 100 % to 33 % (all 20 glitch decoys flagged); disorder run gives an identical event set. Rendezvous precision is 10/12: two alerts on synthetic vessels match no target. The clean baseline shows 4,280 RENDEZVOUS alerts (689 per 1,000 vessel-hours), almost certainly quayside/anchorage pairs, since the port mask is not built. Not done: coverage-mask ablation (no mask exists), manual labelling of the 30-per-detector review sample (`data/eval/review_baseline.json`), the hysteresis ablation shows no effect on injected data (targets sit at 200-400 m), and the injected CSV has not been run through the Docker stack.

> **Where benchmarks and metrics stand after 4.2:** done. `observability/metrics.py` holds one Prometheus registry; the API serves it on `/metrics`, trackers and the rendezvous stage on `DARKWAKE_METRICS_PORT` (9100 in compose, not published); `docker compose --profile observability up` adds Prometheus (DNS service discovery over `--scale tracker=N`) and a provisioned Grafana dashboard. `bench/b1..b4` run the real services as processes against the compose Postgres/Redis in a sandbox (`darkwake_bench`, Redis db 14) and write `bench/results/*.json`; `darkwake eval readme` renders B1-B5 into the README between markers, and a unit test fails if the README is stale. Measured (600k rows, 16 logical CPUs, laptop, Postgres/Redis on the same machine): B1 5.9k / 10.9k / 18.4k entries/s for 1 / 2 / 4 trackers (1.85x, 3.13x); the production Core insert is 29x the ORM `add_all` path. B2 at 2,000 msg/s: ingest-to-commit p50/p99 is 39/180 ms with no lateness and 2.4/4.0 s with `ALLOWED_LATENESS` = 60 s (event time ran 24x faster than wall time, so the buffer costs lateness / 24). B3 adds PostGIS: with GiST it is on par with H3 (219 ms vs 286 ms at 20k); without an index it is as bad as naive. B4: 5 of 5 kills leave an empty event-set and positions diff against the clean run (3,033 events); shards are re-acquired 12-18 s after the kill (the 15 s lease TTL is the floor). Deviations: B4 kills a process, not `docker kill`; B2 times persisted fixes (ingest stamp to commit), not event emission, because events carry no ingest stamp; B1/B4 use the first 600k / 400k rows, not the full 6 h. Not built: ingest metrics (the ingestor is one-shot, nothing to scrape).

### Phase 3 · Distribution, spatial join, live UI (week 3)
| Slice | Deliverable | Done when | Own it |
|-------|-------------|-----------|--------|
| 3.1 ✅ | Leases + epoch fencing + XAUTOCLAIM takeover + deadletter; N trackers | chaos test: kill 1 of 2 → survivor takes shards; **event diff empty** | leases, fencing tokens, PEL |
| 3.2 ✅ | `spatial_index.py`: naive + H3 join; Hypothesis equivalence test | property test passes; B3 script runs | H3, resolution choice, complexity |
| 3.3 ✅ | Rendezvous stage: slow samples, global watermark, pair state machine with hysteresis | e2e on fixture with synthetic pair → one OPEN + one CLOSE | repartitioning, min-watermark, hysteresis |
| 3.4 ✅ | `/events` (keyset) + `/ws/events` fan-out with bounded queues | slow-client test gets disconnected, others unaffected | WebSocket backpressure |
| 3.5 ✅ | Thin UI (§7.2) | demo flow works at 100× | — (keep small) |

### Phase 4 · Proof & polish (week 4)
| Slice | Deliverable | Done when |
|-------|-------------|-----------|
| 4.1 ✅ | `eval inject` + `eval score` + ablations | B5 table generated from JSON |
| 4.2 ✅ | Benchmarks B1–B4 + Prometheus metrics (+ optional Grafana profile) | README tables rendered from `bench/results` |
| 4.3 ✅ | README: architecture diagram, results, trade-offs, demo GIF; ADRs | a stranger can run the demo in 3 commands |
| 4.4 | *(optional, cut first)* `aisstream.py` live adapter → same `PositionReport` | live mode runs for 10 min with no errors |

**Cut order if behind schedule:** 4.4 → Grafana → B2 → PostGIS variant in B3 → rendezvous port mask. **Never cut:** idempotency, the crash-recovery test, the evaluation (§8). Those are the differentiators.

---

## 12. Decisions (all approved)

| # | Decision | Recommendation | Alternative |
|---|----------|----------------|-------------|
| D1 | Shard count K | ✅ **8** (fixed; > max planned workers) | 16 |
| D2 | Shard function | ✅ **`crc32(str(mmsi)) % K`** | `mmsi % K` |
| D3 | Ownership model | ✅ **Approved:** Redis lease + epoch fencing (Phase 3), kept minimal; static in Phase 1 | static compose assignment only (simpler, no takeover) |
| D4 | Rendezvous stage | ✅ **Separate single-instance stage** via `positions.slow` | spatially sharded stage (v2) |
| D5 | `positions` storage | ✅ **Approved:** 10 s sampling *after* detection, and anchor fixes are always stored (§5.1) | store every fix |
| D6 | Hot-path validation | ✅ **Pydantic v2** (measure; switch only if a bottleneck) | msgspec |
| D7 | Payload codec | ✅ **orjson in field `d`** (debuggable) | msgpack |
| D8 | Region / window | ✅ **Danish straits, 6 h, one day** + a different day for the coverage mask | Øresund only (smaller) |
| D9 | Basemap tiles | ✅ **OpenFreeMap or Carto dark** (no key) — confirm terms in Phase 3 | MapTiler free key |
| D10 | Python / tooling | ✅ **3.12 + uv + ruff + mypy strict** | Poetry |
| D11 | Integration test infra | ✅ **Approved:** run against the docker compose services, the same file locally and in CI | testcontainers |

### Rejected alternatives (each becomes a short ADR)

- **Kafka:** the right tool at real scale (native partitions, retention, replay). Rejected for v1 because of operational weight on a laptop and because building partitioning, ownership and recovery on Redis is the learning goal. The ADR states when to switch.
- **Celery / RQ:** task queues with no ordering or key affinity, which is the wrong abstraction for stateful stream processing.
- **A single stream + one consumer group:** no key affinity, so per-vessel state would race (refinement #1).
- **TimescaleDB:** nice for time-series rollups, but unnecessary for v1 queries. Easy to add later.
- **ML anomaly models:** opaque and hard to defend line by line. Rule-based detectors with measured precision/recall are the stronger v1 story.

## 13. Out of scope for v1

Loiter detector, identity-conflict detector, auth/multi-tenancy, Kubernetes, cloud deployment, satellite AIS, land-mask spoof checks, vessel enrichment from external registries, horizontal scaling of the rendezvous stage.
