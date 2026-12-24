from datetime import time

import pytest
from pydantic import ValidationError

from rs_ingest.settings import IngestSettings

REQUIRED = {
    "RS_DB_URL": "postgresql+psycopg://u:p@localhost:5498/rs",
    "SCHWAB_API_KEY": "key",
    "SCHWAB_API_SECRET": "hunter2",
    "RS_EDGAR_USER_AGENT": "RocketStocks test@example.com",
}


def _set_required(monkeypatch):
    for name, value in REQUIRED.items():
        monkeypatch.setenv(name, value)


def test_defaults(monkeypatch):
    _set_required(monkeypatch)
    settings = IngestSettings(_env_file=None)
    assert settings.rs_db_url == REQUIRED["RS_DB_URL"]


def test_supervision_defaults_and_env_overrides(monkeypatch):
    _set_required(monkeypatch)
    settings = IngestSettings(_env_file=None)
    assert settings.token_poll_seconds == 60.0
    assert settings.schwab_calls_per_minute == 120
    assert settings.shutdown_grace_seconds == 30.0

    monkeypatch.setenv("RS_INGEST_SHUTDOWN_GRACE_SECONDS", "10")
    settings = IngestSettings(_env_file=None)
    assert settings.shutdown_grace_seconds == 10.0


def test_daily_bars_stop_time_defaults_to_3am_and_reads_the_environment(monkeypatch):
    _set_required(monkeypatch)
    assert IngestSettings(_env_file=None).daily_bars_stop_at == time(3, 0)

    monkeypatch.setenv("RS_INGEST_DAILY_BARS_STOP_AT", "04:30")
    assert IngestSettings(_env_file=None).daily_bars_stop_at == time(4, 30)


def test_volume_surge_defaults_and_env_overrides(monkeypatch):
    _set_required(monkeypatch)
    settings = IngestSettings(_env_file=None)
    assert settings.volume_surge_min_price == 1.0
    assert settings.volume_surge_min_dollar_volume == 1_000_000.0
    assert settings.volume_surge_start_minutes == 30
    assert settings.volume_surge_posting is False
    assert settings.volume_surge_volume_only_posting is True

    monkeypatch.setenv("RS_INGEST_VOLUME_SURGE_START_MINUTES", "15")
    monkeypatch.setenv("RS_INGEST_VOLUME_SURGE_POSTING", "true")
    monkeypatch.setenv("RS_INGEST_VOLUME_SURGE_VOLUME_ONLY_POSTING", "false")
    settings = IngestSettings(_env_file=None)
    assert settings.volume_surge_start_minutes == 15
    assert settings.volume_surge_posting is True
    assert settings.volume_surge_volume_only_posting is False


def test_secret_not_leaked_in_repr(monkeypatch):
    _set_required(monkeypatch)
    settings = IngestSettings(_env_file=None)
    assert "hunter2" not in repr(settings)
    assert settings.schwab_api_secret.get_secret_value() == "hunter2"


def test_missing_required_fails(monkeypatch):
    for name in REQUIRED:
        monkeypatch.delenv(name, raising=False)
    with pytest.raises(ValidationError):
        IngestSettings(_env_file=None)


def test_edgar_identity_is_required(monkeypatch):
    _set_required(monkeypatch)
    monkeypatch.delenv("RS_EDGAR_USER_AGENT")
    with pytest.raises(ValidationError, match="rs_edgar_user_agent"):
        IngestSettings(_env_file=None)


def test_edgar_identity_cannot_be_blank(monkeypatch):
    _set_required(monkeypatch)
    monkeypatch.setenv("RS_EDGAR_USER_AGENT", "")
    with pytest.raises(ValidationError, match="rs_edgar_user_agent"):
        IngestSettings(_env_file=None)


def test_edgar_identity_is_read_from_env(monkeypatch):
    _set_required(monkeypatch)
    assert IngestSettings(_env_file=None).rs_edgar_user_agent == REQUIRED["RS_EDGAR_USER_AGENT"]


def test_metrics_port_default_and_override(monkeypatch):
    _set_required(monkeypatch)
    assert IngestSettings(_env_file=None).metrics_port == 9090
    monkeypatch.setenv("RS_INGEST_METRICS_PORT", "9190")
    assert IngestSettings(_env_file=None).metrics_port == 9190
