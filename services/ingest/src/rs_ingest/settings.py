"""Ingest configuration via pydantic-settings.

RS_DB_URL is the same variable rs_migrate consumes; SCHWAB_API_KEY /
SCHWAB_API_SECRET are the credentials the Schwab login tools read. Ingest's
own tunables carry an RS_INGEST_ prefix so a stray shell export (SYMBOL, ...)
can never silently reconfigure the daemon.

The .env file is resolved from the working directory - run from the repo root
in dev; a missing required variable is a loud
exit-1, never a silent default.
"""

from datetime import time

from pydantic import Field, SecretStr
from pydantic_settings import BaseSettings, SettingsConfigDict

LOGIN_HINT = "run /setup schwab in Discord, or: python -m rs_ingest.tools.login --manual"


class VolumeSurgeVariables(BaseSettings):
    """The Volume surge variables, apart so that the nightly Track record run and the launch
    test, which hold no Schwab secrets, read them as the daemon does."""

    model_config = SettingsConfigDict(env_file=".env", extra="ignore")

    # The least last price and normal dollar volume a stock needs, how long after the open
    # judging starts, whether its hits may post and whether those without a price move may.
    # While it posts, it shares the daily budget with Popularity surge.
    volume_surge_min_price: float = Field(1.0, ge=0, validation_alias="RS_INGEST_VOLUME_SURGE_MIN_PRICE")
    volume_surge_min_dollar_volume: float = Field(
        1_000_000.0, ge=0, validation_alias="RS_INGEST_VOLUME_SURGE_MIN_DOLLAR_VOLUME"
    )
    volume_surge_start_minutes: int = Field(30, ge=0, validation_alias="RS_INGEST_VOLUME_SURGE_START_MINUTES")
    volume_surge_posting: bool = Field(False, validation_alias="RS_INGEST_VOLUME_SURGE_POSTING")
    volume_surge_volume_only_posting: bool = Field(
        True, validation_alias="RS_INGEST_VOLUME_SURGE_VOLUME_ONLY_POSTING"
    )


class IngestSettings(VolumeSurgeVariables):
    rs_db_url: str
    schwab_api_key: str
    schwab_api_secret: SecretStr
    schwab_callback_url: str = "https://127.0.0.1:8182"
    # EDGAR requires a declared identity (e.g. "RocketStocks you@example.com").
    rs_edgar_user_agent: str = Field(min_length=1)

    # Prometheus side-port: compose publishes it 127.0.0.1-only.
    metrics_port: int = Field(9090, validation_alias="RS_INGEST_METRICS_PORT")
    # Daemon supervision: how often a dead Schwab token is checked for renewal,
    # and the bound on in-flight jobs at SIGTERM (compose stop_grace_period must exceed it).
    token_poll_seconds: float = Field(60.0, gt=0, validation_alias="RS_INGEST_TOKEN_POLL_SECONDS")
    shutdown_grace_seconds: float = Field(
        30.0, ge=0, validation_alias="RS_INGEST_SHUTDOWN_GRACE_SECONDS"
    )
    # Fallback poll for `/setup schwab` requests; NOTIFY normally wakes the handler at once.
    auth_poll_seconds: float = Field(15.0, gt=0, validation_alias="RS_INGEST_AUTH_POLL_SECONDS")
    # Shared by every Schwab job through one limiter; the default is Schwab's documented limit.
    schwab_calls_per_minute: int = Field(120, ge=1, validation_alias="RS_INGEST_SCHWAB_CALLS_PER_MINUTE")
    # Central clock time after the evening starts that the daily bars pass stops at, so it never
    # runs into the morning pass (07:00 ET).
    daily_bars_stop_at: time = Field(time(3, 0), validation_alias="RS_INGEST_DAILY_BARS_STOP_AT")
    # The alert NOTIFY channel is intentionally NOT here: it is a fixed wire
    # contract shared with the bot, not a per-deployment tunable -
    # rs_persistence.NOTIFY_CHANNEL is its single source of truth.
