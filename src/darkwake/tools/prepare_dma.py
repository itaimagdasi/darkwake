"""Download Danish Maritime Authority (DMA) daily AIS dumps and cut replayable slices.

    python -m darkwake.tools.prepare_dma download 2026-12-10
    python -m darkwake.tools.prepare_dma slice data/raw/aisdk-2026-12-10.zip \\
        data/replay/kattegat.csv --start "2026-12-10 06:00:00" --end "2026-12-10 12:00:00" \\
        --bbox 9.5,55.3,12.8,58.2

A slice keeps the raw rows **unmodified**: duplicates, base stations and invalid
coordinates stay in, because the ingestor and tracker are supposed to deal with real
dirt. The only filters are a time window, a bounding box and an optional MMSI list.

Facts this module relies on (measured, see docs/data.md):
- the timestamp format is ``dd/mm/yyyy HH:MM:SS`` in UTC;
- daily files are already sorted by timestamp, so a slice is verified, not re-sorted;
- "not available" positions use lat 91 / lon 181, but real rows mix them (lat 91, lon 0),
  so validity is checked per coordinate.
"""

from __future__ import annotations

import argparse
import csv
import gzip
import io
import sys
import urllib.request
import zipfile
from collections.abc import Iterator, Sequence
from contextlib import contextmanager
from dataclasses import dataclass
from datetime import datetime
from pathlib import Path
from typing import IO

BASE_URL = "http://aisdata.ais.dk.s3.eu-central-1.amazonaws.com"
TIMESTAMP_COL, MMSI_COL, LAT_COL, LON_COL = 0, 2, 3, 4


class UnsortedInputError(ValueError):
    """Raised when rows go backwards in time; a replay must be in event-time order."""


def sort_key(ts: str) -> str:
    """``dd/mm/yyyy HH:MM:SS`` -> ``yyyy-mm-dd HH:MM:SS`` (lexicographic == chronological).

    Plain string slicing is ~20x faster than ``strptime`` across 16M rows a day.
    """
    return f"{ts[6:10]}-{ts[3:5]}-{ts[0:2]} {ts[11:19]}"


@dataclass(frozen=True, slots=True)
class BBox:
    min_lon: float
    min_lat: float
    max_lon: float
    max_lat: float

    @classmethod
    def parse(cls, text: str) -> BBox:
        min_lon, min_lat, max_lon, max_lat = (float(v) for v in text.split(","))
        if not (min_lon < max_lon and min_lat < max_lat):
            raise ValueError(f"bbox must be min_lon,min_lat,max_lon,max_lat; got {text!r}")
        return cls(min_lon, min_lat, max_lon, max_lat)

    def contains(self, lon: float, lat: float) -> bool:
        return self.min_lon <= lon <= self.max_lon and self.min_lat <= lat <= self.max_lat


@dataclass(frozen=True, slots=True)
class SliceSpec:
    start: str  # inclusive, "yyyy-mm-dd HH:MM:SS" (UTC)
    end: str  # exclusive
    bbox: BBox | None = None
    mmsis: frozenset[str] | None = None


def _position_is_valid(lat_s: str, lon_s: str) -> tuple[float, float] | None:
    try:
        lat, lon = float(lat_s), float(lon_s)
    except ValueError:
        return None
    if -90 <= lat <= 90 and -180 <= lon <= 180:
        return lat, lon
    return None


def keep(row: Sequence[str], spec: SliceSpec) -> bool:
    """Decide whether one raw row belongs in the slice (time window checked by caller)."""
    if spec.mmsis is not None and row[MMSI_COL] not in spec.mmsis:
        return False
    if spec.bbox is None:
        return True
    position = _position_is_valid(row[LAT_COL], row[LON_COL])
    if position is None:
        # Keep unusable positions: they carry no location to filter on, and the ingestor's
        # rejection path (91/181, garbage) must see real examples.
        return True
    lat, lon = position
    return spec.bbox.contains(lon, lat)


def slice_rows(rows: Iterator[list[str]], spec: SliceSpec) -> Iterator[list[str]]:
    """Yield rows inside the spec, verifying event-time order and stopping after ``end``."""
    previous = ""
    for row in rows:
        key = sort_key(row[TIMESTAMP_COL])
        if key < previous:
            raise UnsortedInputError(f"timestamp {key} after {previous}: input is not sorted")
        previous = key
        if key < spec.start:
            continue
        if key >= spec.end:
            return  # sorted input: nothing later can match
        if keep(row, spec):
            yield row


@contextmanager
def open_csv(path: Path) -> Iterator[IO[str]]:
    """Open a DMA ``.zip`` (first member), ``.csv.gz`` or ``.csv`` as text."""
    if path.suffix == ".zip":
        with zipfile.ZipFile(path) as zf, zf.open(zf.infolist()[0]) as raw:
            yield io.TextIOWrapper(raw, encoding="utf-8", newline="")
    elif path.suffix == ".gz":
        with gzip.open(path, "rt", encoding="utf-8", newline="") as fh:
            yield fh
    else:
        with path.open(encoding="utf-8", newline="") as fh:
            yield fh


@contextmanager
def create_csv(path: Path) -> Iterator[IO[str]]:
    path.parent.mkdir(parents=True, exist_ok=True)
    if path.suffix == ".gz":
        with gzip.open(path, "wt", encoding="utf-8", newline="") as fh:
            yield fh
    else:
        with path.open("w", encoding="utf-8", newline="") as fh:
            yield fh


def run_slice(source: Path, target: Path, spec: SliceSpec) -> int:
    """Write the slice (header + matching rows) and return the number of data rows.

    Writes to ``<target>.part`` and renames on success, so a failure (e.g. unsorted
    input) never leaves a truncated slice that looks complete.
    """
    part = target.with_name(target.name + ".part")
    written = 0
    try:
        with open_csv(source) as src, create_csv(part) as dst:
            reader = csv.reader(src)
            writer = csv.writer(dst, lineterminator="\n")
            writer.writerow(next(reader))  # keep DMA's header verbatim, incl. "# Timestamp"
            for row in slice_rows(reader, spec):
                writer.writerow(row)
                written += 1
    except BaseException:
        part.unlink(missing_ok=True)
        raise
    part.replace(target)
    return written


def utc_timestamp(text: str) -> str:
    """argparse type: validate ``YYYY-MM-DD HH:MM:SS`` so string comparison is chronological."""
    datetime.strptime(text, "%Y-%m-%d %H:%M:%S")  # raises ValueError on a bad format
    return text


def download(date: str, raw_dir: Path) -> Path:
    """Fetch ``aisdk-<date>.zip`` into ``raw_dir`` (atomic rename, size verified)."""
    name = f"aisdk-{date}.zip"
    target = raw_dir / name
    part = target.with_suffix(".zip.part")
    raw_dir.mkdir(parents=True, exist_ok=True)
    with urllib.request.urlopen(f"{BASE_URL}/{name}", timeout=60) as response:
        expected = int(response.headers["Content-Length"])
        if target.exists() and target.stat().st_size == expected:
            print(f"{target} already complete ({expected:,} bytes)")
            return target
        received = 0
        with part.open("wb") as out:
            while chunk := response.read(1 << 20):
                out.write(chunk)
                received += len(chunk)
    if received != expected:
        part.unlink()
        raise OSError(f"{name}: got {received:,} bytes, expected {expected:,}")
    part.replace(target)  # atomic: a crash never leaves a truncated file under the real name
    print(f"downloaded {target} ({received:,} bytes)")
    return target


def main(argv: Sequence[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="python -m darkwake.tools.prepare_dma")
    sub = parser.add_subparsers(dest="command", required=True)

    dl = sub.add_parser("download", help="fetch one daily zip from the DMA bucket")
    dl.add_argument("date", help="YYYY-MM-DD")
    dl.add_argument("--raw-dir", type=Path, default=Path("data/raw"))

    sl = sub.add_parser("slice", help="cut a time window / bbox / MMSI subset")
    sl.add_argument("source", type=Path, help=".zip, .csv.gz or .csv")
    sl.add_argument("target", type=Path, help=".csv or .csv.gz")
    sl.add_argument(
        "--start", required=True, type=utc_timestamp, help='inclusive, "YYYY-MM-DD HH:MM:SS" UTC'
    )
    sl.add_argument(
        "--end", required=True, type=utc_timestamp, help='exclusive, "YYYY-MM-DD HH:MM:SS" UTC'
    )
    sl.add_argument("--bbox", type=BBox.parse, help="min_lon,min_lat,max_lon,max_lat")
    sl.add_argument("--mmsi", help="comma-separated MMSIs to keep")

    args = parser.parse_args(argv)
    if args.command == "download":
        download(args.date, args.raw_dir)
    else:
        mmsis = frozenset(args.mmsi.split(",")) if args.mmsi else None
        spec = SliceSpec(start=args.start, end=args.end, bbox=args.bbox, mmsis=mmsis)
        rows = run_slice(args.source, args.target, spec)
        print(f"wrote {rows:,} rows to {args.target}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
