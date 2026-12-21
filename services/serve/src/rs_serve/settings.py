"""Serve configuration via pydantic-settings.

RS_DB_URL is the same variable the other services consume; serve's own
variables carry an RS_SERVE_ prefix so a stray shell export can never silently
reconfigure it. The .env file is resolved from the working directory.
"""

from pydantic import Field, SecretStr, field_validator
from pydantic_settings import BaseSettings, SettingsConfigDict


class ServeSettings(BaseSettings):
    # hide_input_in_errors: a rejected key must not be logged with the error.
    model_config = SettingsConfigDict(env_file=".env", extra="ignore", hide_input_in_errors=True)

    rs_db_url: str
    api_key: SecretStr = Field(validation_alias="RS_SERVE_API_KEY")
    # Where the server listens. Compose sets 0.0.0.0 inside the container and publishes
    # the port on RS_SERVE_BIND; a host-side run stays on loopback.
    host: str = Field("127.0.0.1", validation_alias="RS_SERVE_HOST")
    port: int = Field(8400, validation_alias="RS_SERVE_PORT")
    # Prometheus side-port: compose publishes it 127.0.0.1-only.
    metrics_port: int = Field(9092, validation_alias="RS_SERVE_METRICS_PORT")

    @field_validator("api_key")
    @classmethod
    def _usable_in_a_header(cls, value: SecretStr) -> SecretStr:
        key = value.get_secret_value()
        if len(key) < 16 or not all("!" <= c <= "~" for c in key):
            raise ValueError(
                "RS_SERVE_API_KEY must be at least 16 printable ASCII characters without spaces; "
                "generate one with `openssl rand -hex 32`"
            )
        return value
