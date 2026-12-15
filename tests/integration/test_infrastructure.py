"""Phase 0 smoke tests: the compose services are up and the schema is migrated to head.

Run with:  docker compose up -d --wait postgres redis
           uv run alembic upgrade head
           uv run pytest tests/integration
"""

from collections.abc import AsyncIterator
from pathlib import Path

import pytest
from alembic.config import Config
from alembic.script import ScriptDirectory
from redis.asyncio import Redis
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncEngine, create_async_engine

from darkwake.config import Settings

pytestmark = pytest.mark.integration

ALEMBIC_INI = Path(__file__).resolve().parents[2] / "alembic.ini"


@pytest.fixture
def settings() -> Settings:
    return Settings()


@pytest.fixture
async def engine(settings: Settings) -> AsyncIterator[AsyncEngine]:
    engine = create_async_engine(str(settings.database_url))
    yield engine
    await engine.dispose()


async def test_postgis_extension_is_installed(engine: AsyncEngine) -> None:
    async with engine.connect() as conn:
        version = (await conn.execute(text("SELECT postgis_lib_version()"))).scalar_one()

    assert version.startswith("3.")


async def test_database_is_migrated_to_head(engine: AsyncEngine) -> None:
    expected_head = ScriptDirectory.from_config(Config(str(ALEMBIC_INI))).get_current_head()

    async with engine.connect() as conn:
        current = (await conn.execute(text("SELECT version_num FROM alembic_version"))).scalar_one()

    assert current == expected_head


async def test_redis_is_at_least_version_7(settings: Settings) -> None:
    # The design relies on 7.0+ stream semantics: XAUTOCLAIM's deleted-IDs reply and the
    # `lag` field of XINFO GROUPS (used for ingest backpressure).
    client = Redis.from_url(str(settings.redis_url))
    try:
        assert await client.ping()
        info = await client.info("server")
    finally:
        await client.aclose()

    major = int(str(info["redis_version"]).split(".")[0])
    assert major >= 7
