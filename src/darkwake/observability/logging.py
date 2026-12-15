"""Structured logging: one JSON object per line on stdout (DESIGN §10).

structlog and the standard library share one pipeline, so uvicorn's, SQLAlchemy's and our
own records all come out in the same shape. Context (``request_id``, ``mmsi``, ``shard``)
lives in ``contextvars``: bind it once where it is known and every line logged below that
point carries it, with no logger passed around.
"""

import logging
import sys
from typing import Literal, TextIO

import structlog
from structlog.typing import Processor

type LogFormat = Literal["json", "console"]


class _StdoutHandler(logging.StreamHandler):  # type: ignore[type-arg]
    """Writes to whatever ``sys.stdout`` is *now*, not what it was when we configured.

    Anything that swaps stdout later (pytest's capture, a supervisor redirecting it) would
    otherwise leave a plain StreamHandler writing to a stale, possibly closed stream.
    """

    def __init__(self) -> None:
        super().__init__()

    @property
    def stream(self) -> TextIO:
        return sys.stdout

    @stream.setter
    def stream(self, _: TextIO) -> None:  # StreamHandler.__init__ assigns it; ignored
        pass


def configure_logging(level: str = "INFO", fmt: LogFormat = "json") -> None:
    """Idempotent: safe to call again (tests, reload)."""
    shared: list[Processor] = [
        structlog.contextvars.merge_contextvars,
        structlog.stdlib.add_log_level,
        structlog.stdlib.add_logger_name,
        structlog.processors.TimeStamper(fmt="iso", utc=True),
        structlog.processors.StackInfoRenderer(),
    ]
    renderer: Processor = (
        structlog.processors.JSONRenderer()
        if fmt == "json"
        else structlog.dev.ConsoleRenderer(colors=sys.stdout.isatty())
    )
    structlog.configure(
        processors=[*shared, structlog.stdlib.ProcessorFormatter.wrap_for_formatter],
        logger_factory=structlog.stdlib.LoggerFactory(),
        wrapper_class=structlog.stdlib.BoundLogger,
        cache_logger_on_first_use=True,
    )
    formatter = structlog.stdlib.ProcessorFormatter(
        # Records from plain `logging` (uvicorn, sqlalchemy) get the same fields first.
        foreign_pre_chain=shared,
        processors=[
            structlog.stdlib.ProcessorFormatter.remove_processors_meta,
            structlog.processors.format_exc_info,
            renderer,
        ],
    )
    handler = _StdoutHandler()
    handler.setFormatter(formatter)
    root = logging.getLogger()
    root.handlers[:] = [handler]
    root.setLevel(level.upper())
    # Our request middleware logs one line per request; uvicorn's access log would duplicate it.
    logging.getLogger("uvicorn.access").disabled = True


def get_logger(name: str | None = None) -> structlog.stdlib.BoundLogger:
    logger: structlog.stdlib.BoundLogger = structlog.get_logger(name)
    return logger
