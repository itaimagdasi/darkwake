"""Runtime configuration.

Every service reads its settings from environment variables prefixed with ``DARKWAKE_``
(or from a local ``.env`` file). This is the single source of truth: the app, Alembic,
and the tests all build connections from :class:`Settings`, never from hard-coded strings.
"""

from functools import lru_cache

from pydantic import Field, PostgresDsn, RedisDsn
from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    model_config = SettingsConfigDict(env_prefix="DARKWAKE_", env_file=".env", extra="ignore")

    # Defaults match docker-compose.yml so `docker compose up` + `uv run ...` just works locally.
    # 127.0.0.1, not "localhost": compose binds IPv4 loopback only, and on Windows
    # "localhost" tries IPv6 ::1 first -> every connect waited ~2 s for a timeout (measured).
    database_url: PostgresDsn = PostgresDsn(
        "postgresql+asyncpg://darkwake:darkwake@127.0.0.1:5432/darkwake"
    )
    redis_url: RedisDsn = RedisDsn("redis://127.0.0.1:6379/0")

    # D1: fixed for the lifetime of a dataset; changing it means drain + replay.
    shard_count: int = Field(default=8, ge=1, le=1024)
    ingest_batch_size: int = Field(default=200, ge=1, le=10_000)


@lru_cache
def get_settings() -> Settings:
    """Process-wide settings, parsed once."""
    return Settings()
