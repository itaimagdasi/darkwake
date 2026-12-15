"""Pins the contract of tests/fixtures/mini.csv (provenance: docs/data.md).

Later tests rely on this file containing specific dirty-data cases; if someone regenerates
it differently, these tests say what broke instead of a detector test failing mysteriously.
"""

import csv
from collections import Counter
from pathlib import Path

import pytest

from darkwake.tools.prepare_dma import sort_key

FIXTURE = Path(__file__).resolve().parents[1] / "fixtures" / "mini.csv"
DMA_COLUMNS = [
    "# Timestamp", "Type of mobile", "MMSI", "Latitude", "Longitude", "Navigational status",
    "ROT", "SOG", "COG", "Heading", "IMO", "Callsign", "Name", "Ship type", "Cargo type",
    "Width", "Length", "Type of position fixing device", "Draught", "Destination", "ETA",
    "Data source type", "A", "B", "C", "D",
]  # fmt: skip


@pytest.fixture(scope="module")
def rows() -> list[list[str]]:
    with FIXTURE.open(encoding="utf-8", newline="") as fh:
        reader = csv.reader(fh)
        assert next(reader) == DMA_COLUMNS
        return list(reader)


def test_fixture_stays_small() -> None:
    assert FIXTURE.stat().st_size < 1_500_000


def test_fixture_is_sorted_by_event_time(rows: list[list[str]]) -> None:
    keys = [sort_key(r[0]) for r in rows]
    assert keys == sorted(keys)


def test_fixture_contains_the_dirty_cases(rows: list[list[str]]) -> None:
    # Base Station and AtoN rows must be rejected by the ingestor.
    assert {"Class A", "Class B", "Base Station", "AtoN"} <= set(Counter(r[1] for r in rows))
    # Lat 91 = "not available". In real data the longitude is NOT always 181 (here it is 0),
    # so the ingestor must reject on either coordinate being out of range.
    assert any(r[3] == "91.000000" and r[4] == "0.000000" for r in rows)
    assert any(len(r[2]) != 9 for r in rows if r[1] == "Class A")  # invalid MMSI
    assert len(rows) - len({tuple(r) for r in rows}) > 1000  # exact duplicates
    assert {"HSC", "Tug", "Tanker"} <= {r[13] for r in rows}
    assert "At anchor" in {r[5] for r in rows}
