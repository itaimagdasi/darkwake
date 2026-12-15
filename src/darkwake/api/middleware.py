"""Request context + one access-log line per request, as a pure ASGI middleware.

Not ``@app.middleware("http")``: that one runs the app in a separate task, so context the
endpoint binds (``mmsi``, ``shard``) would be invisible to the access-log line written
here afterwards. A pure ASGI middleware awaits the app in the same task, so it sees them.
"""

import time
import uuid

from starlette.datastructures import Headers, MutableHeaders
from starlette.types import ASGIApp, Message, Receive, Scope, Send
from structlog.contextvars import bind_contextvars, clear_contextvars

from darkwake.observability.logging import get_logger
from darkwake.observability.metrics import API_REQUESTS, API_SECONDS

log = get_logger(__name__)
REQUEST_ID_HEADER = "x-request-id"


class AccessLogMiddleware:
    def __init__(self, app: ASGIApp) -> None:
        self.app = app

    async def __call__(self, scope: Scope, receive: Receive, send: Send) -> None:
        if scope["type"] != "http":
            await self.app(scope, receive, send)
            return
        clear_contextvars()  # nothing may leak from the previous request on this task
        request_id = Headers(scope=scope).get(REQUEST_ID_HEADER) or uuid.uuid4().hex
        bind_contextvars(request_id=request_id)
        status = 500  # what the client sees if the app dies before responding
        started = time.perf_counter()

        async def send_wrapper(message: Message) -> None:
            nonlocal status
            if message["type"] == "http.response.start":
                status = message["status"]
                MutableHeaders(scope=message)[REQUEST_ID_HEADER] = request_id
            await send(message)

        try:
            await self.app(scope, receive, send_wrapper)
        except Exception:
            log.exception("request_failed", **_fields(scope, status, started))
            raise
        _observe(scope, status, started)
        log.info("request", **_fields(scope, status, started))


def _observe(scope: Scope, status: int, started: float) -> None:
    """Count by route *template* (``/events/{event_id}``), never by raw path: bounded labels."""
    route = getattr(scope.get("route"), "path", None) or "unmatched"
    API_REQUESTS.labels(route, str(status)).inc()
    API_SECONDS.labels(route).observe(time.perf_counter() - started)


def _fields(scope: Scope, status: int, started: float) -> dict[str, object]:
    return {
        "method": scope["method"],
        "path": scope["path"],
        "status": status,
        "duration_ms": round((time.perf_counter() - started) * 1000, 2),
    }
