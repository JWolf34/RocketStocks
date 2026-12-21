import pytest
from pydantic import ValidationError

from rs_serve.settings import ServeSettings

KEY = "0123456789abcdef"


def _settings(monkeypatch, key: str) -> ServeSettings:
    monkeypatch.setenv("RS_DB_URL", "postgresql+psycopg://u:p@localhost:5498/rs")
    monkeypatch.setenv("RS_SERVE_API_KEY", key)
    return ServeSettings(_env_file=None)


def test_defaults_to_loopback_and_hides_the_key(monkeypatch):
    settings = _settings(monkeypatch, KEY)

    assert (settings.host, settings.port, settings.metrics_port) == ("127.0.0.1", 8400, 9092)
    assert KEY not in repr(settings)


# Compose passes an unset key through as "", and .env.example's placeholder must not serve.
@pytest.mark.parametrize("key", ["", "generate_me", "too-short", "has a space in the key", "non-ascii-kéy-000000"])
def test_an_unusable_key_is_refused_without_being_echoed(monkeypatch, key):
    with pytest.raises(ValidationError, match="RS_SERVE_API_KEY") as raised:
        _settings(monkeypatch, key)

    assert "input_value" not in str(raised.value)
