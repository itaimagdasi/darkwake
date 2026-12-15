"""Readiness checks: can this instance serve traffic *right now*?

Liveness answers "is the process up" and must never depend on other services: if it did, a
Postgres outage would make the orchestrator restart every API instance, which fixes nothing
and turns an outage into a restart storm. Readiness answers "are my dependencies usable",
and failing it only takes the instance out of rotation.
"""

from collections.abc import Awaitable, Callable
from pathlib import Path

import redis.asyncio as aioredis
from alembic.config import Config
from alembic.script import ScriptDirectory
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncEngine

type Check = Callable[[], Awaitable[None]]  # returns normally = healthy, raises = not


def database_check(engine: AsyncEngine) -> Check:
    async def check() -> None:
        async with engine.connect() as conn:
            await conn.execute(text("SELECT 1"))

    return check


def redis_check(client: aioredis.Redis) -> Check:
    async def check() -> None:
        await client.ping()

    return check


def migrations_head(alembic_ini: Path) -> str:
    """The revision the code expects, read from the migration scripts on disk."""
    head = ScriptDirectory.from_config(Config(str(alembic_ini))).get_current_head()
    if head is None:
        raise RuntimeError(f"no migrations found via {alembic_ini}")
    return head


def migrations_check(engine: AsyncEngine, head: str) -> Check:
    """The database must be at exactly the revision this code was written against."""

    async def check() -> None:
        async with engine.connect() as conn:
            current = await conn.scalar(text("SELECT version_num FROM alembic_version"))
        if current != head:
            raise RuntimeError(f"database at {current!r}, code expects {head!r}")

    return check
