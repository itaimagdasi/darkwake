"""Open DMA inputs as text, whatever their packaging."""

import gzip
import io
import zipfile
from collections.abc import Iterator
from contextlib import contextmanager
from pathlib import Path
from typing import IO


@contextmanager
def open_csv(path: Path) -> Iterator[IO[str]]:
    """Open a DMA ``.zip`` (first member), ``.csv.gz`` or ``.csv`` as streamed text."""
    if path.suffix == ".zip":
        with zipfile.ZipFile(path) as zf, zf.open(zf.infolist()[0]) as raw:
            yield io.TextIOWrapper(raw, encoding="utf-8", newline="")
    elif path.suffix == ".gz":
        with gzip.open(path, "rt", encoding="utf-8", newline="") as fh:
            yield fh
    else:
        with path.open(encoding="utf-8", newline="") as fh:
            yield fh
