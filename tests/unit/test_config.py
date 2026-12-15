import pytest
from pydantic import ValidationError

from darkwake.config import Settings
from darkwake.detectors.gap import GapConfig
from darkwake.detectors.spoof import SpoofConfig

ENV_VARS = ("DARKWAKE_DATABASE_URL", "DARKWAKE_REDIS_URL")


@pytest.fixture(autouse=True)
def clean_env(monkeypatch: pytest.MonkeyPatch) -> None:
    """Isolate each test from the developer's shell environment."""
    for var in ENV_VARS:
        monkeypatch.delenv(var, raising=False)


def test_defaults_point_at_ipv4_loopback_compose_services() -> None:
    settings = Settings(_env_file=None)

    assert settings.database_url.scheme == "postgresql+asyncpg"
    assert settings.database_url.hosts()[0]["host"] == "127.0.0.1"
    assert str(settings.redis_url) == "redis://127.0.0.1:6379/0"


def test_environment_overrides_defaults(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("DARKWAKE_DATABASE_URL", "postgresql+asyncpg://u:p@db.internal:6543/x")
    monkeypatch.setenv("DARKWAKE_REDIS_URL", "redis://cache.internal:6380/2")

    settings = Settings(_env_file=None)

    assert settings.database_url.hosts()[0]["port"] == 6543
    assert str(settings.redis_url) == "redis://cache.internal:6380/2"


def test_rejects_non_postgres_database_url(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("DARKWAKE_DATABASE_URL", "mysql://u:p@localhost:3306/x")

    with pytest.raises(ValidationError):
        Settings(_env_file=None)


def test_watermark_defaults() -> None:
    settings = Settings(_env_file=None)

    assert settings.watermark_interval_ms == 5000
    assert settings.allowed_lateness_ms == 60_000
    assert settings.dedupe_window == 32


def test_spoof_settings_build_a_detector_config() -> None:
    s = Settings()
    cfg = SpoofConfig(
        min_jump_km=s.spoof_min_jump_km,
        vmax_kn=s.spoof_vmax_kn,
        vmax_hsc_kn=s.spoof_vmax_hsc_kn,
        confirmation=s.spoof_confirmation,
        confirm_max_fixes=s.spoof_confirm_max_fixes,
    )
    assert cfg == SpoofConfig()  # the two sets of defaults must not drift apart


def test_gap_settings_build_a_detector_config() -> None:
    s = Settings(_env_file=None)
    cfg = GapConfig(
        gap_ms=s.gap_ms,
        track_min_fixes=s.gap_track_min_fixes,
        track_window_ms=s.gap_track_window_ms,
        min_sog_kn=s.gap_min_sog_kn,
        edge_margin_km=s.gap_edge_margin_km,
        coverage_min=s.gap_coverage_min,
        use_coverage=s.gap_coverage_mask,
    )
    assert cfg == GapConfig()  # the two sets of defaults must not drift apart
    assert s.replay_bbox is None


def test_replay_bbox_is_read_from_json_env(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("DARKWAKE_REPLAY_BBOX", "[7.5, 54.5, 13.0, 58.0]")
    assert Settings(_env_file=None).replay_bbox == (7.5, 54.5, 13.0, 58.0)


def test_rendezvous_and_slow_settings_build_the_detector_configs() -> None:
    from darkwake.detectors.rendezvous import RendezvousConfig
    from darkwake.services.rendezvous import rendezvous_config
    from darkwake.services.tracker import processor_config
    from darkwake.tracking.processor import ProcessorConfig

    s = Settings(_env_file=None)
    assert rendezvous_config(s) == RendezvousConfig()
    cfg = processor_config(s)
    assert (cfg.slow_interval_ms, cfg.slow_max_sog_kn) == (
        ProcessorConfig().slow_interval_ms,
        ProcessorConfig().slow_max_sog_kn,
    )


def test_rendezvous_settings_can_be_overridden(monkeypatch: pytest.MonkeyPatch) -> None:
    from darkwake.services.rendezvous import rendezvous_config

    monkeypatch.setenv("DARKWAKE_RDV_T_MIN_MS", "120000")
    monkeypatch.setenv("DARKWAKE_RDV_HYSTERESIS", "false")
    cfg = rendezvous_config(Settings(_env_file=None))
    assert (cfg.t_min_ms, cfg.use_hysteresis) == (120_000, False)
