import json
import logging

import pytest
from structlog.contextvars import bind_contextvars, clear_contextvars

from darkwake.observability.logging import configure_logging, get_logger


@pytest.fixture(autouse=True)
def _clean_context() -> None:
    clear_contextvars()


def lines(capsys: pytest.CaptureFixture[str]) -> list[dict[str, object]]:
    return [json.loads(line) for line in capsys.readouterr().out.splitlines() if line]


def test_json_line_has_standard_fields(capsys: pytest.CaptureFixture[str]) -> None:
    configure_logging("INFO", "json")
    get_logger("t").info("hello", answer=42)
    [line] = lines(capsys)
    assert line["event"] == "hello"
    assert line["answer"] == 42
    assert line["level"] == "info"
    assert line["logger"] == "t"
    assert str(line["timestamp"]).endswith("Z")


def test_bound_context_appears_on_every_line(capsys: pytest.CaptureFixture[str]) -> None:
    configure_logging("INFO", "json")
    bind_contextvars(mmsi=219000123, shard=5)
    get_logger("t").info("a")
    get_logger("other").warning("b")
    first, second = lines(capsys)
    assert (first["mmsi"], first["shard"]) == (219000123, 5)
    assert (second["mmsi"], second["shard"]) == (219000123, 5)


def test_stdlib_records_use_the_same_format(capsys: pytest.CaptureFixture[str]) -> None:
    configure_logging("INFO", "json")
    bind_contextvars(request_id="r1")
    logging.getLogger("uvicorn.error").info("from stdlib")
    [line] = lines(capsys)
    assert line["event"] == "from stdlib"
    assert line["logger"] == "uvicorn.error"
    assert line["request_id"] == "r1"


def test_level_filters(capsys: pytest.CaptureFixture[str]) -> None:
    configure_logging("WARNING", "json")
    get_logger("t").info("quiet")
    get_logger("t").warning("loud")
    assert [x["event"] for x in lines(capsys)] == ["loud"]


def test_exception_is_one_json_line(capsys: pytest.CaptureFixture[str]) -> None:
    configure_logging("INFO", "json")
    try:
        raise ValueError("boom")
    except ValueError:
        get_logger("t").exception("failed")
    [line] = lines(capsys)
    assert "ValueError: boom" in str(line["exception"])
