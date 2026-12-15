# Data: DMA historical AIS

Everything here was **checked against the real files on 2026-12-15**, not taken on faith from
documentation. Numbers come from one full streaming pass over `aisdk-2026-12-10.zip`.

## Source

| | |
|---|---|
| Publisher | Danish Maritime Authority (DMA). The shore-based AIS network is now operated by the Danish Emergency Management Agency |
| Info page | <https://www.dma.dk/safety-at-sea/navigational-information/ais-data> |
| Listing UI | <http://aisdata.ais.dk/> (a JavaScript front end for a public S3 bucket) |
| Bucket | `http://aisdata.ais.dk.s3.eu-central-1.amazonaws.com` |
| Daily file | `aisdk-YYYY-MM-DD.zip`: recent days at the bucket root, older years under `YYYY/` |
| Size | ~590–680 MB zipped, **2.93 GB** CSV, **~16.1 M rows** per day |
| Latency | a day's file appears about 3 days later (e.g. 2026-12-12 was uploaded 2026-12-15 00:16 UTC) |
| Format doc | `!_README_information_CSV_files.txt` in the bucket root (column list) |

## Terms of use (summary, not legal advice)

- DMA describes historical AIS data as **free to download**. Access is granted under the Danish act on re-use of public-sector information (PSI act).
- The [AIS data management policy](https://www.dma.dk/safety-at-sea/navigational-information/ais-data/ais-data-management-policy) adds conditions:
  - recipients must handle the data lawfully;
  - it must **not be combined with other data in a way that identifies persons** without a permit from the Danish Data Protection Agency;
  - DMA gives no guarantee of correctness and accepts no liability.
- **No explicit licence** (e.g. Creative Commons) and **no explicit redistribution clause** is stated for the historical files. No attribution requirement is stated either.

**What this project does about it:**
- Raw dumps are **never committed**. `data/` is gitignored, and anyone reproducing the work downloads them from DMA.
- Only `tests/fixtures/mini.csv` is committed: 5,198 rows covering 20 minutes and 9 identities, unmodified, with DMA credited as the source here and in the README.
- **No person-level enrichment.** We never join AIS with registries or other data about owners. That keeps us inside the "do not identify persons" condition, and it is listed as out of scope in DESIGN §13. Class B pleasure craft can belong to private individuals, so this rule matters.
- *Open question:* if the repo is published widely, it is worth confirming with DMA that redistributing a small excerpt is fine (contact details are on the info page).

## Timestamps are UTC (verified, not assumed)

The README gives the format `31/12/2015 23:59:59` but **does not state a timezone**. Test: on **2026-03-29**, Danish clocks jump from 02:00 to 03:00 (CET → CEST).

- If timestamps were local time, hour `02` would be **missing** that day.
- Measured: hour `02` has **712,161 rows**, in line with its neighbours (01: 711,596; 03: 696,666). The day runs from `00:00:00` to `23:59:58` with no hole.

So the timestamps are **not Danish wall-clock time**. UTC is the natural reading. A fixed UTC+1 offset cannot be ruled out from this file alone, but there is no sign of it. The pipeline treats them as **UTC**.

## Columns (26)

The header line is literally `# Timestamp,Type of mobile,MMSI,...,Data source type,A,B,C,D`. Note the `# ` prefix on the first column, and that the README's `Size A..D` columns are headed just `A,B,C,D`.

## Measured quirks (2026-12-10, full day)

| Quirk | Measured | Consequence for the design |
|---|---|---|
| Ordering | **0** backward steps in 16.1 M rows | replay tool verifies order instead of sorting; disorder is injected on purpose (§8) |
| Exact duplicate rows (same second) | **6.2 M (38%)** | dedupe in the tracker (§4) is essential, not an edge case |
| Same MMSI + same second + different position | **28,140** | `conflicting_duplicate` metric; MMSI-conflict / spoof signal |
| Lat > 90 or lon > 180 ("not available" = 91 / 181) | **27,702** | ingestor rejects if *either* coordinate is out of range. Real rows pair lat 91 with lon **0**, not just the textbook 91/181 |
| Non-vessel rows | Base Station 986,785 · AtoN 172,576 · SAR Airborne 4,705 · MOB device 4,479 · EPIRB 9 | ingestor keeps Class A/B only |
| MMSI length ≠ 9 (Class A/B) | **61 k rows** (lengths 2, 4, 7, 8) | ingestor rejects invalid MMSIs |
| SOG | empty 55,622; "not available" (≥ 102.3) 13; junk up to 102.2 | Spoof uses *implied* speed from positions, never reported SOG |
| Decimal separator | `.` (the README's example shows `,`) | parse as float, no locale handling |
| Navigational status / ship type | **text** (`"At anchor"`, `"HSC"`, `"Tug"`) | adapter maps text → ITU codes (DESIGN §2) |
| Static fields (IMO, name, ship type, …) | often `Unknown` / empty on position rows | vessel static data is *merged* across rows, never overwritten with "Unknown" |
| Data source type | `AIS` on every row | not useful as a dedupe key |

## Working set

| Artifact | Command | Result |
|---|---|---|
| Raw day | `uv run python -m darkwake.tools.prepare_dma download 2026-12-10` | `data/raw/aisdk-2026-12-10.zip` (590,869,018 B) |
| Coverage day (D8) | `... download 2026-03-29` | `data/raw/aisdk-2026-03-29.zip` (621,776,613 B), also the DST test day |
| Replay | `... slice data/raw/aisdk-2026-12-10.zip data/replay/kattegat-2026-12-10T06-12.csv --start "2026-12-10 06:00:00" --end "2026-12-10 12:00:00" --bbox 9.5,55.3,12.8,58.2` | **2,031,259 rows**, 364 MB, ~1 min |
| Fixture | `... slice data/replay/kattegat-2026-12-10T06-12.csv tests/fixtures/mini.csv --start "2026-12-10 06:00:00" --end "2026-12-10 06:20:00" --mmsi 219017081,470689000,248886000,219027899,259258000,3638,219012003,2655148,992651038` | **5,198 rows**, 980 KB, committed |

The bbox `9.5,55.3,12.8,58.2` covers Skagerrak/Kattegat, the Skagen anchorage and the northern Øresund/Great Belt approaches. Over the full day it holds 7.4 M of the 16.1 M rows and 1,360 of 2,740 vessels.

Rows with an unusable position (91/181, unparseable) **bypass the bbox filter** on purpose, so the ingestor's rejection path sees real examples.

## Fixture contents (`tests/fixtures/mini.csv`)

10 Dec 2026, 06:00–06:20 UTC, raw rows (2,670 exact duplicates included). The contract is pinned by `tests/unit/test_fixture_mini.py`.

| MMSI | Identity | Rows | Why it's there |
|---|---|---|---|
| 219017081 | EXPRESS 1, HSC ferry, ~37 kn | 1,271 | HSC speed threshold (Spoof `V_MAX`) |
| 470689000 | GULF PETROLEUM 4, tanker at anchor | 1,069 | slow vessel: rendezvous candidate, Gap ineligible |
| 248886000 | TRANS FJELL, tanker under way | 982 | 21 same-second/different-position conflicts |
| 3638 | Class A, 4-digit MMSI | 653 | invalid MMSI → rejected |
| 219027899 | SVITZER VESTRI, tug | 445 | excluded ship type for rendezvous |
| 2655148 | base station | 343 | non-vessel → rejected |
| 992651038 | VARBERG 1, AtoN | 215 | non-vessel → rejected |
| 259258000 | BELA MARIE, fishing | 197 | every row lat 91 / lon 0 → rejected (position not available) |
| 219012003 | Class B | 23 | sparse Class B reporting cadence |
