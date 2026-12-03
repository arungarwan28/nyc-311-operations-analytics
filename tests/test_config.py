from __future__ import annotations

import pytest

from nyc311.config import Settings


def test_settings_backfill_timeout_defaults_to_240(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.delenv("NYC311_BACKFILL_TIMEOUT", raising=False)

    settings = Settings.from_env()

    assert settings.backfill_timeout_seconds == 240
    assert settings.resource_csv_url.endswith("/resource/erm2-nwe9.csv")


def test_settings_reads_backfill_timeout_from_env(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv("NYC311_BACKFILL_TIMEOUT", "300")

    assert Settings.from_env().backfill_timeout_seconds == 300


def test_settings_rejects_non_positive_backfill_timeout() -> None:
    with pytest.raises(ValueError, match="backfill_timeout_seconds"):
        Settings(backfill_timeout_seconds=0)


def test_settings_catchup_defaults_and_env(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.delenv("NYC311_OVERLAP_MINUTES", raising=False)
    monkeypatch.delenv("NYC311_CATCHUP_MEMORY_LIMIT_MB", raising=False)

    settings = Settings.from_env()

    assert settings.overlap_minutes == 15
    assert settings.catchup_memory_limit_mb == 1024

    monkeypatch.setenv("NYC311_OVERLAP_MINUTES", "0")
    monkeypatch.setenv("NYC311_CATCHUP_MEMORY_LIMIT_MB", "256")
    settings = Settings.from_env()

    assert settings.overlap_minutes == 0
    assert settings.catchup_memory_limit_mb == 256


def test_settings_rejects_invalid_catchup_values() -> None:
    with pytest.raises(ValueError, match="overlap_minutes"):
        Settings(overlap_minutes=-1)
    with pytest.raises(ValueError, match="catchup_memory_limit_mb"):
        Settings(catchup_memory_limit_mb=0)


def test_settings_raw_retention_defaults_and_env(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.delenv("NYC311_RAW_RETENTION_DAYS", raising=False)

    assert Settings.from_env().raw_retention_days == 60

    monkeypatch.setenv("NYC311_RAW_RETENTION_DAYS", "0")
    assert Settings.from_env().raw_retention_days == 0


def test_settings_rejects_negative_raw_retention() -> None:
    with pytest.raises(ValueError, match="raw_retention_days"):
        Settings(raw_retention_days=-1)
