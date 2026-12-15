"""``GET /metrics``: Prometheus text exposition of the process registry (DESIGN §1)."""

from fastapi import APIRouter, Response

from darkwake.observability.metrics import render

router = APIRouter(tags=["health"])
CONTENT_TYPE = "text/plain; version=0.0.4; charset=utf-8"


@router.get("/metrics", include_in_schema=False)
async def metrics() -> Response:
    return Response(render(), media_type=CONTENT_TYPE)
