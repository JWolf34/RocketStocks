"""RocketStocks v2 persistence: repositories and TimescaleDB access."""

from pathlib import Path

from alembic.config import Config

from rs_persistence.alerts import (
    NOTIFY_CHANNEL,
    AlertDelivery,
    AlertPost,
    AlertRepository,
    PendingAlert,
)
from rs_persistence.auth_requests import (
    AUTH_NOTIFY_CHANNEL,
    AUTH_REQUEST_WINDOW,
    AuthRequestRepository,
)
from rs_persistence.candidates import CandidateRepository
from rs_persistence.chains import ChainRepository
from rs_persistence.channel_settings import (
    ALERT_CHANNEL,
    PAPER_TRADING_CHANNEL,
    ChannelSetting,
    ChannelSettingRepository,
)
from rs_persistence.daily_bars import DailyBarRepository
from rs_persistence.earnings_snapshots import EarningsSnapshotRepository
from rs_persistence.engine import build_engine, build_session_factory, psycopg_conninfo
from rs_persistence.fill_delivery import FillDeliveryRepository, PendingFill
from rs_persistence.intraday import IntradayRepository
from rs_persistence.models import (
    AlertRow,
    BarRequestRow,
    Base,
    CandidateRow,
    ChainFetchRow,
    ChannelSettingRow,
    DailyBarRow,
    EarningsSnapshotRow,
    IntradayBackfillRow,
    IntradayPollRow,
    IntradayReadingRow,
    OptionContractRow,
    OptionOpenInterestRow,
    OutcomeRow,
    PaperCloseRow,
    PaperFillRow,
    PaperHoldRow,
    PaperNoticeRow,
    PaperSplitRow,
    PaperTradeRequestRow,
    PaperViewRow,
    PopularitySnapshotRow,
    ReportDeliveryRow,
    ReportUseRow,
    SchwabAuthRequestRow,
    SchwabBudgetRow,
    SchwabTokenNoticeRow,
    SchwabTokenRow,
    TrackRecordRow,
    TriggerPostingRow,
    TriggerRoleRow,
    UniverseListingRow,
    UniverseSnapshotRow,
    UnpricedSymbolRow,
)
from rs_persistence.paper_notices import (
    NOTICE_NOTIFY_CHANNEL,
    PaperNoticeRepository,
    PendingNotice,
)
from rs_persistence.paper_splits import PaperSplitRepository
from rs_persistence.paper_trades import (
    FILL_NOTIFY_CHANNEL,
    TRADE_NOTIFY_CHANNEL,
    TRADE_REQUEST_WINDOW,
    PaperTradeRepository,
)
from rs_persistence.paper_views import PaperViewRepository
from rs_persistence.popularity import PopularityRepository
from rs_persistence.report_delivery import PendingReport, ReportDeliveryRepository
from rs_persistence.report_uses import ReportUseRepository
from rs_persistence.schwab_budget import SchwabBudget
from rs_persistence.token_notices import TokenNoticeRepository
from rs_persistence.token_store import SchwabTokenStore
from rs_persistence.track_records import TrackRecordRepository
from rs_persistence.trigger_posting import TriggerPostingRepository
from rs_persistence.trigger_roles import TriggerRoleRepository
from rs_persistence.universe import UniverseRepository


def migration_config(db_url: str) -> Config:
    """Alembic config targeting the in-package migrations.

    Built programmatically (no alembic.ini) so it works identically for
    editable installs, wheels, and Docker images - the migrations ship
    inside the package.
    """
    config = Config()
    config.set_main_option("script_location", str(Path(__file__).resolve().parent / "migrations"))
    config.set_main_option("sqlalchemy.url", db_url)
    return config


__all__ = [
    "ALERT_CHANNEL",
    "NOTICE_NOTIFY_CHANNEL",
    "AUTH_NOTIFY_CHANNEL",
    "AUTH_REQUEST_WINDOW",
    "NOTIFY_CHANNEL",
    "AlertDelivery",
    "AlertPost",
    "AlertRepository",
    "AlertRow",
    "AuthRequestRepository",
    "Base",
    "BarRequestRow",
    "CandidateRepository",
    "CandidateRow",
    "ChainFetchRow",
    "ChainRepository",
    "ChannelSetting",
    "ChannelSettingRepository",
    "ChannelSettingRow",
    "FILL_NOTIFY_CHANNEL",
    "FillDeliveryRepository",
    "PAPER_TRADING_CHANNEL",
    "PendingFill",
    "PendingNotice",
    "TrackRecordRepository",
    "TrackRecordRow",
    "DailyBarRepository",
    "DailyBarRow",
    "EarningsSnapshotRepository",
    "EarningsSnapshotRow",
    "IntradayBackfillRow",
    "IntradayPollRow",
    "IntradayReadingRow",
    "IntradayRepository",
    "OptionContractRow",
    "OptionOpenInterestRow",
    "OutcomeRow",
    "PaperCloseRow",
    "PaperFillRow",
    "PaperNoticeRepository",
    "PaperNoticeRow",
    "PaperHoldRow",
    "PaperSplitRepository",
    "PaperSplitRow",
    "PaperTradeRepository",
    "PaperTradeRequestRow",
    "PaperViewRepository",
    "PaperViewRow",
    "TRADE_NOTIFY_CHANNEL",
    "TRADE_REQUEST_WINDOW",
    "PendingAlert",
    "PendingReport",
    "PopularityRepository",
    "PopularitySnapshotRow",
    "ReportDeliveryRepository",
    "ReportDeliveryRow",
    "ReportUseRepository",
    "ReportUseRow",
    "SchwabAuthRequestRow",
    "SchwabBudget",
    "SchwabBudgetRow",
    "SchwabTokenNoticeRow",
    "SchwabTokenRow",
    "SchwabTokenStore",
    "TokenNoticeRepository",
    "TriggerPostingRepository",
    "TriggerPostingRow",
    "TriggerRoleRepository",
    "TriggerRoleRow",
    "UniverseListingRow",
    "UniverseRepository",
    "UniverseSnapshotRow",
    "UnpricedSymbolRow",
    "build_engine",
    "build_session_factory",
    "psycopg_conninfo",
    "migration_config",
]
