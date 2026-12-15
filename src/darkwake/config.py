"""Runtime configuration.

Every service reads its settings from environment variables prefixed with ``DARKWAKE_``
(or from a local ``.env`` file). This is the single source of truth: the app, Alembic,
and the tests all build connections from :class:`Settings`, never from hard-coded strings.
"""

from functools import lru_cache
from pathlib import Path
from typing import Literal, Self

from pydantic import Field, PostgresDsn, RedisDsn, model_validator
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

    # Event time (DESIGN §3.4, P1). The ingestor appends a `wm` heartbeat to every shard each
    # time event time crosses one of these intervals, so an idle shard's watermark still moves.
    watermark_interval_ms: int = Field(default=5000, ge=1)
    # How far behind the newest event time a fix may arrive and still be put in order.
    # Bigger = tolerates more disorder, but every alert is delayed by this much.
    allowed_lateness_ms: int = Field(default=60_000, ge=0)
    # Per vessel: how many recent fixes to remember for duplicate detection.
    dedupe_window: int = Field(default=32, ge=1)
    # D5 (DESIGN §5.1): `positions` keeps the first accepted fix of each vessel per bucket of
    # event time, plus every fix an event refers to. Detection always sees every fix.
    sample_bucket_ms: int = Field(default=10_000, ge=1)

    # Rendezvous (DESIGN §6.3). Trackers forward slow vessels' fixes; the stage joins them.
    slow_interval_ms: int = Field(default=60_000, ge=1)  # per vessel, at most one sample per this
    slow_max_sog_kn: float = Field(default=3.0, ge=0)
    rdv_d_km: float = Field(default=0.5, gt=0)  # "close": within this, exact haversine
    rdv_t_min_ms: int = Field(default=60 * 60_000, ge=1)  # continuous proximity before OPEN
    rdv_tick_ms: int = Field(default=60_000, ge=1)
    rdv_stale_ms: int = Field(default=5 * 60_000, ge=1)  # older samples do not join
    rdv_close_stale_ms: int = Field(default=10 * 60_000, ge=1)  # silent this long: close
    rdv_close_factor: float = Field(default=1.5, ge=1)  # hysteresis: leave at factor * d
    rdv_close_ticks: int = Field(default=2, ge=1)
    rdv_hysteresis: bool = True  # False = the ablation of §8

    # Spoof detector (DESIGN §6.1). Speeds in knots; a jump needs both distance and speed.
    spoof_min_jump_km: float = Field(default=1.0, ge=0)
    spoof_vmax_kn: float = Field(default=50.0, gt=0)
    spoof_vmax_hsc_kn: float = Field(default=70.0, gt=0)  # high-speed craft
    spoof_confirmation: bool = True  # False = the ablation of §8
    spoof_confirm_max_fixes: int = Field(default=3, ge=1)

    # Gap detector (DESIGN §6.2). Event-time durations in ms.
    gap_ms: int = Field(default=30 * 60_000, ge=1)  # silence that makes a "dark gap"
    gap_track_min_fixes: int = Field(default=10, ge=1)  # "track established": this many...
    gap_track_window_ms: int = Field(default=60 * 60_000, ge=1)  # ...within this window
    gap_min_sog_kn: float = Field(default=2.0, ge=0)  # slower than this is not "sailing"
    gap_edge_margin_km: float = Field(default=10.0, ge=0)
    gap_coverage_min: float = Field(default=0.5, ge=0, le=1)
    gap_coverage_mask: bool = True  # False = the ablation of §8
    # The region the replay was filtered to: min_lon, min_lat, max_lon, max_lat (JSON in env).
    # Unset = the edge rule has nothing to measure against and is off.
    replay_bbox: tuple[float, float, float, float] | None = None

    # Worker identity (DESIGN §3.3). Unique among live workers: it names the lease owner, the
    # heartbeat and the Redis consumer. Unset = "<hostname>-<pid>" (a restart is then a
    # takeover by XAUTOCLAIM); set it to make a restart reclaim its own leases at once.
    tracker_id: str | None = Field(default=None, min_length=1)
    # Shard leases: owner renews every `lease_renew_ms`, expires after `lease_ttl_ms`. The TTL
    # is the failover time after a hard kill; renew must be well under it (3x here).
    lease_ttl_ms: int = Field(default=15_000, ge=2)
    lease_renew_ms: int = Field(default=5_000, ge=1)
    # An entry delivered more often than this (it kills its worker each time) is dead-lettered.
    max_deliveries: int = Field(default=5, ge=1)
    tracker_read_count: int = Field(default=500, ge=1, le=10_000)  # per stream per read
    tracker_block_ms: int = Field(default=1000, ge=1)

    # Logging (observability/logging.py): JSON in production, readable lines for a terminal.
    log_level: Literal["DEBUG", "INFO", "WARNING", "ERROR"] = "INFO"
    log_format: Literal["json", "console"] = "json"

    # Prometheus (DESIGN §1): workers (tracker, rendezvous, ingest) serve /metrics on this port
    # in a side thread; 0 = off. The API serves /metrics on its own port. Several workers on
    # one host (benchmarks) each need their own port.
    metrics_port: int = Field(default=0, ge=0, le=65535)

    # API (DESIGN §7.1). Loopback by default; compose overrides the host (slice 1.5).
    api_host: str = "127.0.0.1"
    api_port: int = Field(default=8000, ge=1, le=65535)
    # Readiness compares the database revision with the head of these migrations.
    alembic_ini: Path = Path("alembic.ini")
    readiness_timeout_s: float = Field(default=2.0, gt=0)
    # Tracks with more fixes than this are Douglas-Peucker simplified; ~0.0005 deg is ~55 m.
    track_simplify_over: int = Field(default=2000, ge=2)
    track_simplify_tolerance_deg: float = Field(default=0.0005, gt=0)

    # Live feed (DESIGN §7.1). Each WebSocket client gets a queue of this size; a client that
    # lets it fill is disconnected (1013) instead of stalling the others.
    ws_queue_size: int = Field(default=100, ge=1)
    ws_snapshot_size: int = Field(default=50, ge=0)  # events sent on connect, before live ones
    ws_close_timeout_s: float = Field(default=1.0, gt=0)  # how long a close frame may take
    events_max_limit: int = Field(default=200, ge=1)  # page size cap for GET /events
    events_default_limit: int = Field(default=50, ge=1)
    # GET /vessels: a vessel stays on the map while its last fix is this recent, in event time
    # relative to the newest fix anywhere. A ship that goes dark drops off the map and its
    # alert takes over.
    vessels_window_s: float = Field(default=900.0, gt=0)
    vessels_max: int = Field(default=5000, ge=1)  # hard cap on one response

    @model_validator(mode="after")
    def _renew_before_expiry(self) -> Self:
        if self.lease_renew_ms >= self.lease_ttl_ms:
            raise ValueError("lease_renew_ms must be below lease_ttl_ms")
        return self


@lru_cache
def get_settings() -> Settings:
    """Process-wide settings, parsed once."""
    return Settings()
