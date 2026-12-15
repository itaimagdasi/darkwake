"""Slice 2.5: checkpoint encoding, entry-id ordering, settings -> detector configs."""

import pytest

from darkwake.config import Settings
from darkwake.detectors.gap import BBox
from darkwake.services.tracker import processor_config
from darkwake.stream.checkpoint import (
    Checkpoint,
    CheckpointVersionError,
    checkpoint_key,
    decode_checkpoint,
    encode_checkpoint,
    epoch_key,
    parse_entry_id,
)
from darkwake.tracking.processor import ProcessorConfig, ShardProcessor


def test_checkpoint_round_trips_with_a_processor_snapshot() -> None:
    state = ShardProcessor(ProcessorConfig()).snapshot()
    checkpoint = Checkpoint(epoch=3, last_id="1717243200000-7", state=state)
    payload = encode_checkpoint(checkpoint)
    assert payload.startswith(b'{"v":1,')  # plain JSON: readable with redis-cli
    assert decode_checkpoint(payload) == checkpoint


def test_checkpoint_of_another_version_is_refused() -> None:
    with pytest.raises(CheckpointVersionError):
        decode_checkpoint(b'{"v":2,"epoch":1,"last_id":null,"state":{}}')


def test_entry_ids_order_numerically_not_as_strings() -> None:
    assert "9-0" > "10-0"  # the trap
    assert parse_entry_id("9-0") < parse_entry_id("10-0")
    assert parse_entry_id("10-2") < parse_entry_id("10-10")
    assert parse_entry_id("5") == (5, 0)


def test_keys_follow_the_design_names() -> None:
    assert checkpoint_key(3) == "ckpt:shard:3"
    assert epoch_key(3) == "epoch:shard:3"


def test_settings_build_the_processor_config(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("DARKWAKE_ALLOWED_LATENESS_MS", "30000")
    monkeypatch.setenv("DARKWAKE_SPOOF_CONFIRMATION", "false")
    monkeypatch.setenv("DARKWAKE_GAP_MS", "600000")
    monkeypatch.setenv("DARKWAKE_REPLAY_BBOX", "[9.0, 55.0, 12.0, 58.0]")
    cfg = processor_config(Settings(_env_file=None))
    assert cfg.allowed_lateness_ms == 30_000
    assert cfg.spoof.confirmation is False
    assert cfg.gap.gap_ms == 600_000
    assert cfg.gap.bbox == BBox(9.0, 55.0, 12.0, 58.0)
