import asyncio

from fastapi import APIRouter, Request, Response

from darkwake.api.readiness import Check
from darkwake.api.schemas import LiveResponse, ReadyResponse
from darkwake.observability.logging import get_logger

router = APIRouter(prefix="/health", tags=["health"])
log = get_logger(__name__)


@router.get("/live", response_model=LiveResponse)
async def live() -> LiveResponse:
    """Process is up. Touches no dependency, on purpose (see api.readiness)."""
    return LiveResponse()


async def _run(name: str, check: Check, timeout_s: float) -> tuple[str, str]:
    try:
        # A hung dependency must not hang the probe: bounded, and reported as "timeout".
        async with asyncio.timeout(timeout_s):
            await check()
    except TimeoutError:
        log.warning("readiness_check_failed", check=name, reason="timeout")
        return name, "timeout"
    except Exception:
        # Detail goes to the log; the (unauthenticated) response only names the check.
        log.warning("readiness_check_failed", check=name, exc_info=True)
        return name, "failed"
    return name, "ok"


@router.get("/ready", response_model=ReadyResponse, responses={503: {"model": ReadyResponse}})
async def ready(request: Request, response: Response) -> ReadyResponse:
    checks: dict[str, Check] = request.app.state.readiness_checks
    timeout_s: float = request.app.state.readiness_timeout_s
    results = await asyncio.gather(*(_run(n, c, timeout_s) for n, c in checks.items()))
    all_ok = all(state == "ok" for _, state in results)
    if not all_ok:
        response.status_code = 503
    return ReadyResponse.model_validate(
        {"status": "ready" if all_ok else "unready", "checks": dict(results)}
    )
