"""Runtime configuration.

Every service reads its settings from environment variables prefixed with ``DARKWAKE_``
(or from a local ``.env`` file). This is the single source of truth: the app, Alembic,
and the tests all build connections from :class:`Settings`, never from hard-coded strings.
"""

from functools import lru_cache

from pydantic import PostgresDsn, RedisDsn
from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    model_config = SettingsConfigDict(env_prefix="DARKWAKE_", env_file=".env", extra="ignore")

    # Defaults match docker-compose.yml so `docker compose up` + `uv run ...` just works locally.
    database_url: PostgresDsn = PostgresDsn(
        "postgresql+asyncpg://darkwake:darkwake@localhost:5432/darkwake"
    )
    redis_url: RedisDsn = RedisDsn("redis://localhost:6379/0")


@lru_cache
def get_settings() -> Settings:
    """Process-wide settings, parsed once."""
    return Settings()
