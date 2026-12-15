"""Isolated infrastructure for integration tests.

- Postgres: a separate ``darkwake_test`` database, created once per session and migrated
  with the real Alembic migrations, so tests never touch dev data in ``darkwake``.
- Redis: database 15, flushed around every test.
"""

import asyncio
import os
import subprocess
import sys
from collections.abc import AsyncIterator, Iterator
from pathlib import Path

import pytest
import redis
import redis.asyncio as aioredis
from sqlalchemy import make_url, text
from sqlalchemy.ext.asyncio import AsyncEngine, create_async_engine

from darkwake.config import Settings

ROOT = Path(__file__).resolve().parents[2]
TEST_DATABASE = "darkwake_test"
REDIS_TEST_DB = 15


async def _create_database(admin_url: str, name: str) -> None:
    # CREATE DATABASE cannot run inside a transaction, hence AUTOCOMMIT.
    engine = create_async_engine(admin_url, isolation_level="AUTOCOMMIT")
    try:
        async with engine.connect() as conn:
            exists = await conn.scalar(
                text("SELECT 1 FROM pg_database WHERE datname = :name"), {"name": name}
            )
            if not exists:
                await conn.execute(text(f'CREATE DATABASE "{name}"'))
    finally:
        await engine.dispose()


@pytest.fixture(scope="session")
def test_database_url() -> str:
    dev_url = make_url(str(Settings().database_url))
    url = dev_url.set(database=TEST_DATABASE).render_as_string(hide_password=False)
    asyncio.run(_create_database(dev_url.render_as_string(hide_password=False), TEST_DATABASE))
    # Same migrations as production, in a subprocess so env.py reads the overridden URL.
    subprocess.run(
        [sys.executable, "-m", "alembic", "upgrade", "head"],
        cwd=ROOT,
        env=os.environ | {"DARKWAKE_DATABASE_URL": url},
        check=True,
        capture_output=True,
    )
    return url


@pytest.fixture
async def engine(test_database_url: str) -> AsyncIterator[AsyncEngine]:
    engine = create_async_engine(test_database_url)
    async with engine.begin() as conn:
        await conn.execute(text("TRUNCATE positions, anomaly_events"))
    yield engine
    await engine.dispose()


def _redis_address() -> tuple[str, int]:
    url = Settings().redis_url
    return url.host or "127.0.0.1", url.port or 6379


@pytest.fixture
def redis_sync() -> Iterator[redis.Redis]:
    host, port = _redis_address()
    client = redis.Redis(host=host, port=port, db=REDIS_TEST_DB)
    client.flushdb()
    yield client
    client.flushdb()
    client.close()


@pytest.fixture
async def redis_async(redis_sync: redis.Redis) -> AsyncIterator[aioredis.Redis]:
    # Depends on redis_sync so the flush-before/flush-after happens exactly once.
    host, port = _redis_address()
    client = aioredis.Redis(host=host, port=port, db=REDIS_TEST_DB)
    yield client
    await client.aclose()
