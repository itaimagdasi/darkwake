"""FastAPI application: wiring only. Resources are passed in, so tests can supply fakes."""

from collections.abc import AsyncIterator, Callable, Mapping
from contextlib import AbstractAsyncContextManager, asynccontextmanager

import redis.asyncio as aioredis
from fastapi import FastAPI
from sqlalchemy.ext.asyncio import AsyncEngine

from darkwake.api import health, tracks
from darkwake.api.middleware import AccessLogMiddleware
from darkwake.api.readiness import (
    Check,
    database_check,
    migrations_check,
    migrations_head,
    redis_check,
)
from darkwake.config import Settings, get_settings
from darkwake.db.engine import make_engine
from darkwake.observability.logging import configure_logging, get_logger

log = get_logger(__name__)

type Lifespan = Callable[[FastAPI], AbstractAsyncContextManager[None]]


def create_app(
    settings: Settings,
    engine: AsyncEngine,
    readiness_checks: Mapping[str, Check],
    lifespan: Lifespan | None = None,
) -> FastAPI:
    app = FastAPI(title="DarkWake", version="0.1.0", lifespan=lifespan)
    app.state.settings = settings
    app.state.engine = engine
    app.state.readiness_checks = dict(readiness_checks)
    app.state.readiness_timeout_s = settings.readiness_timeout_s

    app.add_middleware(AccessLogMiddleware)
    app.include_router(health.router)
    app.include_router(tracks.router)
    return app


def create_app_from_env() -> FastAPI:
    """uvicorn entrypoint (``--factory``): real database, real Redis, closed on shutdown."""
    settings = get_settings()
    configure_logging(settings.log_level, settings.log_format)
    engine = make_engine(str(settings.database_url))
    client = aioredis.Redis.from_url(str(settings.redis_url))
    checks = {
        "database": database_check(engine),
        "redis": redis_check(client),
        "migrations": migrations_check(engine, migrations_head(settings.alembic_ini)),
    }

    @asynccontextmanager
    async def lifespan(_: FastAPI) -> AsyncIterator[None]:
        log.info("api_started", shards=settings.shard_count)
        yield
        await engine.dispose()
        await client.aclose()
        log.info("api_stopped")

    return create_app(settings, engine, checks, lifespan)
