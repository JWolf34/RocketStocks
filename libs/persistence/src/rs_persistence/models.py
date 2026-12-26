"""SQLAlchemy declarative models - the persistence shapes.

These are internal to rs_persistence; repositories convert to/from the
rs_domain Pydantic models so internal fields never leak.

alerts.delivery is the bot's delivery cursor (its sweep takes the rows still pending or
sending); post_attempts caps its retries. A row marked sending keeps the `sending_at` of
its first send, and a posted row the Discord `message_id` and, for an Alert, the
`thread_id` of the thread started from it.

`day` on alerts and candidate is the US Eastern calendar day of the row's instant,
computed by the database so it can never disagree with `triggered_at` / `hit_at`.
"""

from datetime import date, datetime
from decimal import Decimal
from typing import Any

from sqlalchemy import (
    CHAR,
    BigInteger,
    Boolean,
    Computed,
    Date,
    Double,
    ForeignKey,
    Identity,
    Index,
    Integer,
    Numeric,
    SmallInteger,
    Text,
    UniqueConstraint,
    text,
)
from sqlalchemy.dialects.postgresql import ARRAY, ENUM, JSONB, TIMESTAMP
from sqlalchemy.orm import DeclarativeBase, Mapped, mapped_column

from rs_domain import (
    AuthRequestState,
    BackfillStatus,
    ChainPass,
    Delivery,
    EarningsOrigin,
    EarningsTime,
    FetchStatus,
    PaperView,
    PopularityOrigin,
    ReadingOrigin,
    TradeSide,
    TradeState,
    Verdict,
)

EASTERN_DAY_OF = "(({column} AT TIME ZONE 'America/New_York')::date)"


class Base(DeclarativeBase):
    pass


class AlertRow(Base):
    __tablename__ = "alerts"
    __table_args__ = (
        # The bot's delivery cursor: a partial index holding only undelivered rows.
        Index("ix_alerts_undelivered", "id", postgresql_where=text("delivery IN ('pending', 'sending')")),
        # One Alert per stock per Eastern day; replies continue an Alert and are exempt.
        Index("uq_alerts_symbol_day", "symbol", "day", unique=True, postgresql_where=text("reply_to IS NULL")),
    )

    id: Mapped[int] = mapped_column(BigInteger, Identity(always=True), primary_key=True)
    symbol: Mapped[str] = mapped_column(Text)
    trigger: Mapped[str] = mapped_column(Text)
    triggered_at: Mapped[datetime] = mapped_column(TIMESTAMP(timezone=True))
    day: Mapped[date] = mapped_column(
        Date, Computed(EASTERN_DAY_OF.format(column="triggered_at"), persisted=True)
    )
    payload: Mapped[dict[str, Any]] = mapped_column(JSONB)
    posted_at: Mapped[datetime | None] = mapped_column(TIMESTAMP(timezone=True), nullable=True)
    rule_version: Mapped[str | None] = mapped_column(Text)
    alert_price: Mapped[float | None] = mapped_column(Double)
    quote_time: Mapped[datetime | None] = mapped_column(TIMESTAMP(timezone=True))
    reply_to: Mapped[int | None] = mapped_column(BigInteger, ForeignKey("alerts.id"))
    post_attempts: Mapped[int] = mapped_column(Integer, server_default=text("0"))
    delivery: Mapped[str] = mapped_column(
        ENUM(*(m.value for m in Delivery), name="alert_delivery", create_type=False),
        server_default=text("'pending'"),
    )
    sending_at: Mapped[datetime | None] = mapped_column(TIMESTAMP(timezone=True), nullable=True)
    message_id: Mapped[int | None] = mapped_column(BigInteger, nullable=True)
    thread_id: Mapped[int | None] = mapped_column(BigInteger, nullable=True)
    channel_id: Mapped[int | None] = mapped_column(BigInteger, nullable=True)


class ReportDeliveryRow(Base):
    """report_delivery: the delivery cursor of the Report owed to one posted Alert's thread,
    with the states, sending mark and attempt count of `alerts`."""

    __tablename__ = "report_delivery"
    __table_args__ = (
        Index(
            "ix_report_delivery_undelivered",
            "alert_id",
            postgresql_where=text("delivery IN ('pending', 'sending')"),
        ),
    )

    alert_id: Mapped[int] = mapped_column(BigInteger, ForeignKey("alerts.id"), primary_key=True, autoincrement=False)
    delivery: Mapped[str] = mapped_column(
        ENUM(*(m.value for m in Delivery), name="alert_delivery", create_type=False),
        server_default=text("'pending'"),
    )
    sending_at: Mapped[datetime | None] = mapped_column(TIMESTAMP(timezone=True), nullable=True)
    posted_at: Mapped[datetime | None] = mapped_column(TIMESTAMP(timezone=True), nullable=True)
    message_id: Mapped[int | None] = mapped_column(BigInteger, nullable=True)
    post_attempts: Mapped[int] = mapped_column(Integer, server_default=text("0"))


class CandidateRow(Base):
    """candidate: every Trigger hit with the selector's verdict. Rows are decided
    once and never updated; the unique key makes a rerun of a boundary a no-op."""

    __tablename__ = "candidate"
    __table_args__ = (
        Index("uq_candidate_hit", "trigger", "rule_version", "symbol", "hit_at", unique=True),
        # A Trigger's candidates in a time window.
        Index("ix_candidate_trigger_hit_at", "trigger", "hit_at"),
        Index("ix_candidate_symbol_day", "symbol", "day"),
        # What an Eastern day has announced (the budget used, what each Alert carried).
        Index("ix_candidate_announced_day", "day", postgresql_where=text("verdict IN ('posted', 'reply')")),
    )

    id: Mapped[int] = mapped_column(BigInteger, Identity(always=True), primary_key=True)
    trigger: Mapped[str] = mapped_column(Text)
    rule_version: Mapped[str] = mapped_column(Text)
    symbol: Mapped[str] = mapped_column(Text)
    hit_at: Mapped[datetime] = mapped_column(TIMESTAMP(timezone=True))
    day: Mapped[date] = mapped_column(Date, Computed(EASTERN_DAY_OF.format(column="hit_at"), persisted=True))
    inputs: Mapped[dict[str, Any]] = mapped_column(JSONB)
    verdict: Mapped[str] = mapped_column(
        ENUM(*(m.value for m in Verdict), name="candidate_verdict", create_type=False)
    )
    decided_at: Mapped[datetime] = mapped_column(TIMESTAMP(timezone=True))
    alert_id: Mapped[int | None] = mapped_column(BigInteger, ForeignKey("alerts.id"))
    raw_score: Mapped[float | None] = mapped_column(Double)
    strength: Mapped[float | None] = mapped_column(Double)


class PopularitySnapshotRow(Base):
    """popularity_snapshot hypertable; `origin` shares its vocabulary
    with rs_domain.PopularityOrigin."""

    __tablename__ = "popularity_snapshot"
    __table_args__ = (Index("ix_popularity_snapshot_ticker_polled_at", "ticker", "polled_at"),)

    polled_at: Mapped[datetime] = mapped_column(TIMESTAMP(timezone=True), primary_key=True)
    ticker: Mapped[str] = mapped_column(Text, primary_key=True)
    rank: Mapped[int] = mapped_column(Integer)
    mentions: Mapped[int] = mapped_column(Integer)
    upvotes: Mapped[int | None] = mapped_column(Integer)
    rank_24h_ago: Mapped[int | None] = mapped_column(Integer)
    mentions_24h_ago: Mapped[int | None] = mapped_column(Integer)
    fetched_at: Mapped[datetime] = mapped_column(TIMESTAMP(timezone=True))
    origin: Mapped[str] = mapped_column(
        ENUM(*(m.value for m in PopularityOrigin), name="popularity_origin", create_type=False)
    )


class DailyBarRow(Base):
    """daily_bar hypertable, partitioned by session_date."""

    __tablename__ = "daily_bar"

    symbol: Mapped[str] = mapped_column(Text, primary_key=True)
    session_date: Mapped[date] = mapped_column(Date, primary_key=True)
    open: Mapped[float] = mapped_column(Double)
    high: Mapped[float] = mapped_column(Double)
    low: Mapped[float] = mapped_column(Double)
    close: Mapped[float] = mapped_column(Double)
    volume: Mapped[int] = mapped_column(BigInteger)
    fetched_at: Mapped[datetime] = mapped_column(TIMESTAMP(timezone=True))
    adjusted: Mapped[bool] = mapped_column(Boolean)


class IntradayReadingRow(Base):
    """intraday_reading hypertable, partitioned by polled_at (the 15-minute mark)."""

    __tablename__ = "intraday_reading"
    __table_args__ = (Index("ix_intraday_reading_symbol_polled_at", "symbol", "polled_at"),)

    polled_at: Mapped[datetime] = mapped_column(TIMESTAMP(timezone=True), primary_key=True)
    symbol: Mapped[str] = mapped_column(Text, primary_key=True)
    price: Mapped[float] = mapped_column(Double)
    previous_close: Mapped[float | None] = mapped_column(Double)
    volume: Mapped[int] = mapped_column(BigInteger)
    quote_time: Mapped[datetime] = mapped_column(TIMESTAMP(timezone=True))
    origin: Mapped[str] = mapped_column(
        ENUM(*(m.value for m in ReadingOrigin), name="reading_origin", create_type=False)
    )
    suspected_split: Mapped[bool] = mapped_column(Boolean, server_default=text("false"))
    volume_scale: Mapped[float | None] = mapped_column(Double)


class IntradayBackfillRow(Base):
    """intraday_backfill: what the backfill last made of each stock."""

    __tablename__ = "intraday_backfill"

    symbol: Mapped[str] = mapped_column(Text, primary_key=True)
    status: Mapped[str] = mapped_column(
        ENUM(*(m.value for m in BackfillStatus), name="backfill_status", create_type=False)
    )
    through: Mapped[date] = mapped_column(Date)
    requested_as: Mapped[str] = mapped_column(Text)
    attempted_at: Mapped[datetime] = mapped_column(TIMESTAMP(timezone=True))


class SchwabBudgetRow(Base):
    """schwab_budget: the one row through which processes space their Schwab calls."""

    __tablename__ = "schwab_budget"

    id: Mapped[int] = mapped_column(SmallInteger, primary_key=True, autoincrement=False)
    next_free_at: Mapped[datetime] = mapped_column(TIMESTAMP(timezone=True))
    priority_at: Mapped[datetime] = mapped_column(TIMESTAMP(timezone=True))


class IntradayPollRow(Base):
    """intraday_poll: how one poll of the intraday job went."""

    __tablename__ = "intraday_poll"

    polled_at: Mapped[datetime] = mapped_column(TIMESTAMP(timezone=True), primary_key=True)
    asked: Mapped[int] = mapped_column(Integer)
    read: Mapped[int] = mapped_column(Integer)
    failed: Mapped[int] = mapped_column(Integer)
    completed_at: Mapped[datetime] = mapped_column(TIMESTAMP(timezone=True))


class BarRequestRow(Base):
    """The earliest start already requested of the price vendor for a symbol."""

    __tablename__ = "bar_request"

    symbol: Mapped[str] = mapped_column(Text, primary_key=True)
    earliest_start: Mapped[date] = mapped_column(Date)


class EarningsSnapshotRow(Base):
    """earnings_snapshot: Nasdaq's earnings calendar as of `snapshot_date` (the session evening
    a nightly snapshot is for, the Eastern fetch date of a backfill), one row per ticker and
    report date. `origin` is in the key so a backfill run on a night the nightly snapshot also
    ran stores beside it, not over it."""

    __tablename__ = "earnings_snapshot"

    origin: Mapped[str] = mapped_column(
        ENUM(*(m.value for m in EarningsOrigin), name="earnings_origin", create_type=False), primary_key=True
    )
    snapshot_date: Mapped[date] = mapped_column(Date, primary_key=True)
    ticker: Mapped[str] = mapped_column(Text, primary_key=True)
    report_date: Mapped[date] = mapped_column(Date, primary_key=True)
    time_of_day: Mapped[str | None] = mapped_column(
        ENUM(*(m.value for m in EarningsTime), name="earnings_time", create_type=False)
    )
    fiscal_quarter: Mapped[str | None] = mapped_column(Text)
    eps_forecast: Mapped[float | None] = mapped_column(Double)
    estimate_count: Mapped[int | None] = mapped_column(Integer)
    eps_actual: Mapped[float | None] = mapped_column(Double)
    surprise_pct: Mapped[float | None] = mapped_column(Double)
    fetched_at: Mapped[datetime] = mapped_column(TIMESTAMP(timezone=True))


class ChainFetchRow(Base):
    """chain_fetch: how one pass's fetch of one underlying ended for one session. A failure
    status is a Tombstone; an empty chain is an observation with no contract rows."""

    __tablename__ = "chain_fetch"

    session_date: Mapped[date] = mapped_column(Date, primary_key=True)
    chain_pass: Mapped[str] = mapped_column(
        ENUM(*(m.value for m in ChainPass), name="chain_pass", create_type=False), primary_key=True
    )
    underlying: Mapped[str] = mapped_column(Text, primary_key=True)
    status: Mapped[str] = mapped_column(
        ENUM(*(m.value for m in FetchStatus), name="chain_fetch_status", create_type=False)
    )
    attempts: Mapped[int] = mapped_column(SmallInteger)
    contract_count: Mapped[int] = mapped_column(Integer)
    fetched_at: Mapped[datetime] = mapped_column(TIMESTAMP(timezone=True))


class OptionContractRow(Base):
    """option_contract hypertable, partitioned by session_date: one contract of one chain
    for one session. Never a placeholder; a chain that could not be fetched has only a
    chain_fetch row."""

    __tablename__ = "option_contract"

    session_date: Mapped[date] = mapped_column(Date, primary_key=True)
    underlying: Mapped[str] = mapped_column(Text, primary_key=True)
    option_symbol: Mapped[str] = mapped_column(Text, primary_key=True)
    expiry: Mapped[date] = mapped_column(Date)
    strike: Mapped[float] = mapped_column(Double)
    put_call: Mapped[str] = mapped_column(CHAR(1))
    bid: Mapped[float] = mapped_column(Double)
    ask: Mapped[float] = mapped_column(Double)
    last: Mapped[float] = mapped_column(Double)
    mark: Mapped[float] = mapped_column(Double)
    bid_size: Mapped[int] = mapped_column(Integer)
    ask_size: Mapped[int] = mapped_column(Integer)
    last_size: Mapped[int] = mapped_column(Integer)
    volume: Mapped[int] = mapped_column(BigInteger)
    quote_time: Mapped[datetime | None] = mapped_column(TIMESTAMP(timezone=True))
    trade_time: Mapped[datetime | None] = mapped_column(TIMESTAMP(timezone=True))
    iv: Mapped[float | None] = mapped_column(Double)
    delta: Mapped[float | None] = mapped_column(Double)
    gamma: Mapped[float | None] = mapped_column(Double)
    theta: Mapped[float | None] = mapped_column(Double)
    vega: Mapped[float | None] = mapped_column(Double)
    rho: Mapped[float | None] = mapped_column(Double)
    underlying_price: Mapped[float | None] = mapped_column(Double)
    multiplier: Mapped[int | None] = mapped_column(SmallInteger)
    expiration_type: Mapped[str | None] = mapped_column(CHAR(1))
    non_standard: Mapped[bool | None] = mapped_column(Boolean)


class OptionOpenInterestRow(Base):
    """option_open_interest hypertable, partitioned by session_date: one contract's open
    interest as the morning pass settled it, for the session whose trading it settled."""

    __tablename__ = "option_open_interest"

    session_date: Mapped[date] = mapped_column(Date, primary_key=True)
    underlying: Mapped[str] = mapped_column(Text, primary_key=True)
    option_symbol: Mapped[str] = mapped_column(Text, primary_key=True)
    open_interest: Mapped[int] = mapped_column(BigInteger)


class UnpricedSymbolRow(Base):
    __tablename__ = "unpriced_symbol"

    symbol: Mapped[str] = mapped_column(Text, primary_key=True)
    first_seen: Mapped[datetime] = mapped_column(TIMESTAMP(timezone=True))
    last_attempt: Mapped[datetime] = mapped_column(TIMESTAMP(timezone=True))
    reason: Mapped[str] = mapped_column(Text)
    requested_as: Mapped[str] = mapped_column(Text)


class UniverseSnapshotRow(Base):
    """universe_snapshot: one row per session date the Universe was taken, with the source
    counts the next night's truncation guard compares against."""

    __tablename__ = "universe_snapshot"

    snapshot_date: Mapped[date] = mapped_column(Date, primary_key=True)
    as_of: Mapped[datetime] = mapped_column(TIMESTAMP(timezone=True))
    nasdaq_listed: Mapped[int] = mapped_column(Integer)
    other_listed: Mapped[int] = mapped_column(Integer)
    options_symbols: Mapped[int | None] = mapped_column(Integer)
    cboe_symbols: Mapped[int | None] = mapped_column(Integer)
    optionable_carried: Mapped[bool] = mapped_column(Boolean)


class UniverseListingRow(Base):
    """universe_listing: every non-test listing of a snapshot; no spans, a listing that
    leaves is simply absent from later dates."""

    __tablename__ = "universe_listing"

    snapshot_date: Mapped[date] = mapped_column(
        Date, ForeignKey("universe_snapshot.snapshot_date", ondelete="CASCADE"), primary_key=True
    )
    symbol: Mapped[str] = mapped_column(Text, primary_key=True)
    security_name: Mapped[str] = mapped_column(Text)
    exchange: Mapped[str] = mapped_column(Text)
    etf: Mapped[bool] = mapped_column(Boolean)
    financial_status: Mapped[str | None] = mapped_column(Text)
    cqs_symbol: Mapped[str | None] = mapped_column(Text)
    nasdaq_symbol: Mapped[str | None] = mapped_column(Text)
    optionable: Mapped[bool] = mapped_column(Boolean)


class OutcomeRow(Base):
    """outcome: what one case did at one horizon. Derived from daily bars and rewritten
    whole for a Trigger version by the nightly job."""

    __tablename__ = "outcome"

    trigger: Mapped[str] = mapped_column(Text, primary_key=True)
    rule_version: Mapped[str] = mapped_column(Text, primary_key=True)
    symbol: Mapped[str] = mapped_column(Text, primary_key=True)
    day: Mapped[date] = mapped_column(Date, primary_key=True)
    horizon: Mapped[int] = mapped_column(SmallInteger, primary_key=True)
    case_at: Mapped[datetime] = mapped_column(TIMESTAMP(timezone=True))
    hit_at: Mapped[datetime] = mapped_column(TIMESTAMP(timezone=True))
    live: Mapped[bool] = mapped_column(Boolean)
    entry_session: Mapped[date] = mapped_column(Date)
    exit_session: Mapped[date] = mapped_column(Date)
    stock_return: Mapped[float] = mapped_column(Double)
    benchmark_return: Mapped[float] = mapped_column(Double)
    excess_return: Mapped[float] = mapped_column(Double)
    typical_move: Mapped[float | None] = mapped_column(Double)
    move_multiple: Mapped[float | None] = mapped_column(Double)
    ordinary_share: Mapped[float | None] = mapped_column(Double)
    kind: Mapped[str] = mapped_column(Text, server_default=text("''"))


class TrackRecordRow(Base):
    """track_record: one row per Trigger version, kind and horizon, rewritten by the nightly job."""

    __tablename__ = "track_record"

    trigger: Mapped[str] = mapped_column(Text, primary_key=True)
    rule_version: Mapped[str] = mapped_column(Text, primary_key=True)
    kind: Mapped[str] = mapped_column(Text, primary_key=True, server_default=text("''"))
    horizon: Mapped[int] = mapped_column(SmallInteger, primary_key=True)
    computed_at: Mapped[datetime] = mapped_column(TIMESTAMP(timezone=True))
    cases: Mapped[int] = mapped_column(Integer)
    live_cases: Mapped[int] = mapped_column(Integer)
    outcomes: Mapped[int] = mapped_column(Integer)
    unpriced: Mapped[int] = mapped_column(Integer)
    split_excluded: Mapped[int] = mapped_column(Integer)
    no_move_size: Mapped[int] = mapped_column(Integer)
    share_at_2x: Mapped[float | None] = mapped_column(Double)
    ordinary_share: Mapped[float | None] = mapped_column(Double)
    median_multiple: Mapped[float | None] = mapped_column(Double)
    median_excess: Mapped[float | None] = mapped_column(Double)
    rest_of_day_cases: Mapped[int] = mapped_column(Integer, server_default=text("0"))
    rest_of_day_median_excess: Mapped[float | None] = mapped_column(Double)
    rest_of_day_share_beating: Mapped[float | None] = mapped_column(Double)
    case_sizes: Mapped[list[float] | None] = mapped_column(ARRAY(Double))
    ordinary_sizes: Mapped[list[float] | None] = mapped_column(ARRAY(Double))


class SchwabAuthRequestRow(Base):
    """schwab_auth_request: the `/setup schwab` handshake. The callback
    URL carries an OAuth code - treat it as a secret and never log it."""

    __tablename__ = "schwab_auth_request"

    id: Mapped[int] = mapped_column(BigInteger, Identity(always=True), primary_key=True)
    created_at: Mapped[datetime] = mapped_column(
        TIMESTAMP(timezone=True), server_default=text("now()")
    )
    requested_by: Mapped[int] = mapped_column(BigInteger)
    state: Mapped[str] = mapped_column(
        ENUM(*(m.value for m in AuthRequestState), name="auth_request_state", create_type=False),
        server_default=text("'requested'"),
    )
    auth_url: Mapped[str | None] = mapped_column(Text)
    callback_url: Mapped[str | None] = mapped_column(Text)
    error: Mapped[str | None] = mapped_column(Text)
    completed_at: Mapped[datetime | None] = mapped_column(TIMESTAMP(timezone=True))


class SchwabTokenNoticeRow(Base):
    """schwab_token_notice: which expiry thresholds were already DM'd for a token issue."""

    __tablename__ = "schwab_token_notice"

    issued_at: Mapped[datetime] = mapped_column(TIMESTAMP(timezone=True), primary_key=True)
    threshold_hours: Mapped[int] = mapped_column(Integer, primary_key=True)
    sent_at: Mapped[datetime] = mapped_column(
        TIMESTAMP(timezone=True), server_default=text("now()")
    )


class TriggerRoleRow(Base):
    """trigger_role: the Discord role an Alert pings for a Trigger. A plain id, not a key:
    the role lives in Discord and may be deleted there."""

    __tablename__ = "trigger_role"

    trigger: Mapped[str] = mapped_column(Text, primary_key=True)
    role_id: Mapped[int] = mapped_column(BigInteger)


class TriggerPostingRow(Base):
    """trigger_posting: what an admin chose for a Trigger to post."""

    __tablename__ = "trigger_posting"

    trigger: Mapped[str] = mapped_column(Text, primary_key=True)
    choice: Mapped[str] = mapped_column(Text)


class ReportUseRow(Base):
    """report_use: one Report `/report` showed, and never which stock it was about."""

    __tablename__ = "report_use"

    id: Mapped[int] = mapped_column(BigInteger, Identity(always=True), primary_key=True)
    discord_user_id: Mapped[int] = mapped_column(BigInteger)
    used_at: Mapped[datetime] = mapped_column(TIMESTAMP(timezone=True))
    shared: Mapped[bool] = mapped_column(Boolean, server_default=text("false"))


class PaperTradeRequestRow(Base):
    """paper_trade_request: a trade the bot asked ingest for. `shares` is null for a sell of
    everything held, until it waits; `refusal` and `facts` say why a refused one was refused;
    `opens_at` is the open a waiting one waits for and `set_aside` the cash held for it, worked
    out at a price of `price_day`, true at `price_at` unless a daily close."""

    __tablename__ = "paper_trade_request"
    __table_args__ = (
        Index("ix_paper_trade_request_open", "id", postgresql_where=text("state = 'requested'")),
    )

    id: Mapped[int] = mapped_column(BigInteger, Identity(always=True), primary_key=True)
    player_id: Mapped[int] = mapped_column(BigInteger)
    requested_at: Mapped[datetime] = mapped_column(TIMESTAMP(timezone=True))
    symbol: Mapped[str] = mapped_column(Text)
    side: Mapped[str] = mapped_column(
        ENUM(*(m.value for m in TradeSide), name="paper_trade_side", create_type=False)
    )
    shares: Mapped[int | None] = mapped_column(BigInteger)
    state: Mapped[str] = mapped_column(
        ENUM(*(m.value for m in TradeState), name="paper_trade_state", create_type=False),
        server_default=text("'requested'"),
    )
    refusal: Mapped[str | None] = mapped_column(Text)
    facts: Mapped[dict[str, Any] | None] = mapped_column(JSONB)
    settled_at: Mapped[datetime | None] = mapped_column(TIMESTAMP(timezone=True))
    opens_at: Mapped[datetime | None] = mapped_column(TIMESTAMP(timezone=True))
    set_aside: Mapped[Decimal | None] = mapped_column(Numeric)
    price_day: Mapped[date | None] = mapped_column(Date)
    price_at: Mapped[datetime | None] = mapped_column(TIMESTAMP(timezone=True))


class PaperNoticeRow(Base):
    """paper_notice: one change to an account its player did not ask for, with the delivery
    cursor of the direct message telling them."""

    __tablename__ = "paper_notice"
    __table_args__ = (
        Index("ix_paper_notice_player_id", "player_id", "happened_at"),
        Index("ix_paper_notice_undelivered", "id", postgresql_where=text("delivery IN ('pending', 'sending')")),
    )

    id: Mapped[int] = mapped_column(BigInteger, Identity(always=True), primary_key=True)
    player_id: Mapped[int] = mapped_column(BigInteger)
    kind: Mapped[str] = mapped_column(Text)
    symbol: Mapped[str] = mapped_column(Text)
    happened_at: Mapped[datetime] = mapped_column(TIMESTAMP(timezone=True))
    facts: Mapped[dict[str, Any]] = mapped_column(JSONB)
    delivery: Mapped[str] = mapped_column(
        ENUM(*(m.value for m in Delivery), name="alert_delivery", create_type=False),
        server_default=text("'pending'"),
    )
    sending_at: Mapped[datetime | None] = mapped_column(TIMESTAMP(timezone=True), nullable=True)
    posted_at: Mapped[datetime | None] = mapped_column(TIMESTAMP(timezone=True), nullable=True)
    message_id: Mapped[int | None] = mapped_column(BigInteger, nullable=True)
    post_attempts: Mapped[int] = mapped_column(Integer, server_default=text("0"))
    post_text: Mapped[str | None] = mapped_column(Text, nullable=True)


class PaperViewRow(Base):
    """paper_view: one time a member opened their positions or the Leaderboard."""

    __tablename__ = "paper_view"

    id: Mapped[int] = mapped_column(BigInteger, Identity(always=True), primary_key=True)
    discord_user_id: Mapped[int] = mapped_column(BigInteger)
    viewed_at: Mapped[datetime] = mapped_column(TIMESTAMP(timezone=True))
    view: Mapped[str] = mapped_column(
        ENUM(*(m.value for m in PaperView), name="paper_view_kind", create_type=False)
    )


class PaperFillRow(Base):
    """paper_fill: one filled paper trade, the record an account is worked out from, with the
    delivery cursor of the line posted for it: the states, sending mark and attempt count of
    `alerts`."""

    __tablename__ = "paper_fill"
    __table_args__ = (
        UniqueConstraint("request_id", name="uq_paper_fill_request_id"),
        Index("ix_paper_fill_player_id", "player_id", "id"),
        Index("ix_paper_fill_undelivered", "id", postgresql_where=text("delivery IN ('pending', 'sending')")),
    )

    id: Mapped[int] = mapped_column(BigInteger, Identity(always=True), primary_key=True)
    request_id: Mapped[int] = mapped_column(BigInteger, ForeignKey("paper_trade_request.id"))
    player_id: Mapped[int] = mapped_column(BigInteger)
    symbol: Mapped[str] = mapped_column(Text)
    side: Mapped[str] = mapped_column(
        ENUM(*(m.value for m in TradeSide), name="paper_trade_side", create_type=False)
    )
    shares: Mapped[int] = mapped_column(BigInteger)
    price: Mapped[Decimal] = mapped_column(Numeric)
    traded_at: Mapped[datetime] = mapped_column(TIMESTAMP(timezone=True))
    filled_at: Mapped[datetime] = mapped_column(TIMESTAMP(timezone=True))
    spy_price: Mapped[Decimal | None] = mapped_column(Numeric)
    delivery: Mapped[str] = mapped_column(
        ENUM(*(m.value for m in Delivery), name="alert_delivery", create_type=False),
        server_default=text("'pending'"),
    )
    sending_at: Mapped[datetime | None] = mapped_column(TIMESTAMP(timezone=True), nullable=True)
    posted_at: Mapped[datetime | None] = mapped_column(TIMESTAMP(timezone=True), nullable=True)
    message_id: Mapped[int | None] = mapped_column(BigInteger, nullable=True)
    post_attempts: Mapped[int] = mapped_column(Integer, server_default=text("0"))
    channel_id: Mapped[int | None] = mapped_column(BigInteger, nullable=True)
    post_text: Mapped[str | None] = mapped_column(Text, nullable=True)


class PaperCloseRow(Base):
    """paper_close: one position closed because its stock left the listings, part of the
    record an account is worked out from. `price_at` is null when `price` is a daily close."""

    __tablename__ = "paper_close"
    __table_args__ = (Index("ix_paper_close_player_id", "player_id", "id"),)

    id: Mapped[int] = mapped_column(BigInteger, Identity(always=True), primary_key=True)
    player_id: Mapped[int] = mapped_column(BigInteger)
    symbol: Mapped[str] = mapped_column(Text)
    shares: Mapped[int] = mapped_column(BigInteger)
    price: Mapped[Decimal] = mapped_column(Numeric)
    price_day: Mapped[date] = mapped_column(Date)
    price_at: Mapped[datetime | None] = mapped_column(TIMESTAMP(timezone=True), nullable=True)
    closed_at: Mapped[datetime] = mapped_column(TIMESTAMP(timezone=True))


class PaperSplitRow(Base):
    """paper_split: a stock's split, part of the record of every account that held it."""

    __tablename__ = "paper_split"
    __table_args__ = (UniqueConstraint("symbol", "day", name="uq_paper_split_symbol_day"),)

    id: Mapped[int] = mapped_column(BigInteger, Identity(always=True), primary_key=True)
    symbol: Mapped[str] = mapped_column(Text)
    day: Mapped[date] = mapped_column(Date)
    new_shares: Mapped[int] = mapped_column(BigInteger)
    old_shares: Mapped[int] = mapped_column(BigInteger)
    price: Mapped[Decimal] = mapped_column(Numeric)
    recorded_at: Mapped[datetime] = mapped_column(TIMESTAMP(timezone=True))


class PaperHoldRow(Base):
    """paper_hold: a stock on hold while it may have split, with what raised the suspicion.
    Rows are kept once released."""

    __tablename__ = "paper_hold"
    __table_args__ = (
        Index("uq_paper_hold_open", "symbol", unique=True, postgresql_where=text("released_at IS NULL")),
    )

    id: Mapped[int] = mapped_column(BigInteger, Identity(always=True), primary_key=True)
    symbol: Mapped[str] = mapped_column(Text)
    day: Mapped[date] = mapped_column(Date)
    held_at: Mapped[datetime] = mapped_column(TIMESTAMP(timezone=True))
    price: Mapped[Decimal] = mapped_column(Numeric)
    price_day: Mapped[date] = mapped_column(Date)
    quoted: Mapped[Decimal] = mapped_column(Numeric)
    previous_close: Mapped[Decimal | None] = mapped_column(Numeric)
    signs: Mapped[str] = mapped_column(Text)
    released_at: Mapped[datetime | None] = mapped_column(TIMESTAMP(timezone=True), nullable=True)
    pinged_at: Mapped[datetime | None] = mapped_column(TIMESTAMP(timezone=True), nullable=True)


class ChannelSettingRow(Base):
    """channel_setting: the channel an admin chose for one kind of post. A plain id, not a
    key: the channel lives in Discord and may be deleted there."""

    __tablename__ = "channel_setting"

    purpose: Mapped[str] = mapped_column(Text, primary_key=True)
    channel_id: Mapped[int] = mapped_column(BigInteger)
    set_at: Mapped[datetime] = mapped_column(TIMESTAMP(timezone=True))


class SchwabTokenRow(Base):
    """Single-row (id = 1, CHECK-enforced) OAuth token store; rev-002."""

    __tablename__ = "schwab_tokens"

    id: Mapped[int] = mapped_column(primary_key=True)
    token_data: Mapped[dict[str, Any]] = mapped_column(JSONB)
    updated_at: Mapped[datetime] = mapped_column(
        TIMESTAMP(timezone=True), server_default=text("now()")
    )
