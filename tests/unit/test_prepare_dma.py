import csv
import zipfile
from pathlib import Path

import pytest

from darkwake.tools.prepare_dma import (
    BBox,
    SliceSpec,
    UnsortedInputError,
    keep,
    run_slice,
    slice_rows,
    sort_key,
)

HEADER = ["# Timestamp", "Type of mobile", "MMSI", "Latitude", "Longitude", "Navigational status"]
KATTEGAT = BBox(9.5, 55.3, 12.8, 58.2)


def row(ts: str, mmsi: str = "219000001", lat: str = "57.0", lon: str = "11.0") -> list[str]:
    return [ts, "Class A", mmsi, lat, lon, "Under way using engine"]


def spec(bbox: BBox | None = None, mmsis: frozenset[str] | None = None) -> SliceSpec:
    return SliceSpec("2026-12-10 06:00:00", "2026-12-10 07:00:00", bbox=bbox, mmsis=mmsis)


def test_sort_key_orders_chronologically_across_months() -> None:
    # As raw dd/mm strings, "31/01" > "01/02" lexicographically; the key fixes that.
    assert sort_key("31/01/2026 23:59:59") < sort_key("01/02/2026 00:00:00")
    assert sort_key("10/12/2026 06:00:00") == "2026-12-10 06:00:00"


def test_bbox_rejects_inverted_corners() -> None:
    with pytest.raises(ValueError, match="bbox"):
        BBox.parse("12.8,55.3,9.5,58.2")


@pytest.mark.parametrize(
    ("lat", "lon", "expected"),
    [
        ("57.0", "11.0", True),  # inside
        ("54.0", "11.0", False),  # south of the box
        ("91.000000", "181.000000", True),  # AIS "not available": kept for the ingestor
        ("garbage", "11.0", True),  # unparseable: kept for the ingestor
    ],
)
def test_keep_filters_by_bbox_but_keeps_unusable_positions(
    lat: str, lon: str, expected: bool
) -> None:
    assert keep(row("10/12/2026 06:00:00", lat=lat, lon=lon), spec(bbox=KATTEGAT)) is expected


def test_keep_filters_by_mmsi() -> None:
    only = spec(mmsis=frozenset({"219000001"}))

    assert keep(row("10/12/2026 06:00:00", mmsi="219000001"), only)
    assert not keep(row("10/12/2026 06:00:00", mmsi="219000002"), only)


def test_slice_window_is_start_inclusive_end_exclusive() -> None:
    rows = [
        row("10/12/2026 05:59:59"),
        row("10/12/2026 06:00:00"),
        row("10/12/2026 06:59:59"),
        row("10/12/2026 07:00:00"),
    ]

    kept = [r[0] for r in slice_rows(iter(rows), spec())]

    assert kept == ["10/12/2026 06:00:00", "10/12/2026 06:59:59"]


def test_slice_rejects_unsorted_input() -> None:
    rows = [row("10/12/2026 06:00:05"), row("10/12/2026 06:00:04")]

    with pytest.raises(UnsortedInputError):
        list(slice_rows(iter(rows), spec()))


def test_slice_keeps_exact_duplicates() -> None:
    duplicate = row("10/12/2026 06:00:00")

    assert len(list(slice_rows(iter([duplicate, list(duplicate)]), spec()))) == 2


def write_zip(path: Path, rows: list[list[str]]) -> None:
    lines = [",".join(HEADER), *(",".join(r) for r in rows)]
    with zipfile.ZipFile(path, "w") as zf:
        zf.writestr("aisdk.csv", "\n".join(lines) + "\n")


def test_run_slice_from_zip_keeps_header_and_matching_rows(tmp_path: Path) -> None:
    source = tmp_path / "aisdk.zip"
    write_zip(source, [row("10/12/2026 06:00:00"), row("10/12/2026 06:00:01", lat="54.0")])
    target = tmp_path / "out" / "slice.csv"

    written = run_slice(source, target, spec(bbox=KATTEGAT))

    with target.open(newline="") as fh:
        out = list(csv.reader(fh))
    assert written == 1
    assert out[0] == HEADER
    assert out[1][0] == "10/12/2026 06:00:00"


def test_run_slice_leaves_no_output_when_input_is_unsorted(tmp_path: Path) -> None:
    source = tmp_path / "aisdk.zip"
    write_zip(source, [row("10/12/2026 06:00:05"), row("10/12/2026 06:00:04")])
    target = tmp_path / "slice.csv"

    with pytest.raises(UnsortedInputError):
        run_slice(source, target, spec())

    assert list(tmp_path.iterdir()) == [source]
