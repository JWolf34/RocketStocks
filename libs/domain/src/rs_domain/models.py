"""Domain models - the validated shapes the rest of v2 consumes.

Prices are float64: the wire delivers JSON floats, the analysis math runs in
float64, and DOUBLE PRECISION round-trips them bit-exactly. NUMERIC/Decimal is
reserved for future accounting-grade tables, never this path.
"""

from datetime import date, timedelta
from enum import StrEnum
from typing import Self

from pydantic import (
    BaseModel,
    ConfigDict,
    NonNegativeInt,
    PositiveFloat,
    PositiveInt,
    model_validator,
)

from rs_domain._types import UtcDatetime


class Alert(BaseModel):
    """A decision to announce, produced by a Trigger. The versioned-rule fields are
    optional. `reply_to` is the id of the Alert a reply continues; it is None for
    an Alert, and the database holds one Alert per stock per Eastern day."""

    model_config = ConfigDict(frozen=True)

    symbol: str
    trigger: str
    triggered_at: UtcDatetime
    payload: dict = {}
    rule_version: str | None = None
    alert_price: float | None = None
    quote_time: UtcDatetime | None = None
    reply_to: int | None = None


class Verdict(StrEnum):
    """What the selector decided about a candidate. Values are the DB enum values."""

    POSTED = "posted"
    REPLY = "reply"
    BELOW_BAR = "below_bar"
    OVER_BUDGET = "over_budget"
    REPEAT = "repeat"
    STALE = "stale"
    # The hit's Trigger is not set to post.
    WITHHELD = "withheld"


# The stock every excess move is measured against.
BENCHMARK = "SPY"

# The Triggers, by the name stored on their Alerts, candidates and Outcomes.
POPULARITY_SURGE = "popularity_surge"
VOLUME_SURGE = "volume_surge"

# After an outage, an Alert or reply older than this (from its hit) is recorded as stale and
# never posted. The bot enforces it; the Outcomes job reads it to know a row can no longer post.
ALERT_STALE_AFTER = timedelta(hours=1)


class PostingChoice(StrEnum):
    """What a Trigger posts, as chosen with `/setup posting`. PRICE_MOVES posts only hits
    with a price move, which only Volume surge has. Values are what is stored."""

    OFF = "off"
    ON = "on"
    PRICE_MOVES = "price_moves"


# What posts with nothing chosen. A Trigger not named here is off.
DEFAULT_POSTING = {POPULARITY_SURGE: PostingChoice.ON}


class VolumeKind(StrEnum):
    """The kinds of Volume surge hit, each with its own Track record: volume alone, or
    volume with a price move. Values are what is stored."""

    VOLUME_ONLY = "volume_only"
    PRICE_MOVE = "price_move"


class Delivery(StrEnum):
    """Where an Alert or reply is in being posted. `sending` means the bot marked it
    before a send, so a row still `sending` after a crash may or may not have posted.
    `stale` means it was too old to post and was recorded instead. Values are the DB
    enum values."""

    PENDING = "pending"
    SENDING = "sending"
    POSTED = "posted"
    STALE = "stale"


class Candidate(BaseModel):
    """One Trigger hit and what the selector made of it. `hit_at` is the poll the
    hit was judged on; `inputs` is what the Trigger decided on,
    including the sub-rules that fired. `alert_id` is the Alert (or reply) the
    candidate produced, None when it produced none. `raw_score` is the hit's distance
    from the stock's own Baseline and `strength` its percentile among the Trigger's
    hits of the trailing 30 days; both are None when the stock had no Baseline."""

    model_config = ConfigDict(frozen=True)

    trigger: str
    rule_version: str
    symbol: str
    hit_at: UtcDatetime
    inputs: dict
    verdict: Verdict
    decided_at: UtcDatetime
    alert_id: int | None = None
    raw_score: float | None = None
    strength: float | None = None


class PopularityOrigin(StrEnum):
    """Where a popularity row came from. Values are the DB column values."""

    LIVE = "live"
    V1_IMPORT = "v1_import"


class PopularitySnapshot(BaseModel):
    """One ticker's ApeWisdom standing at one poll boundary. `polled_at` is the
    UTC half-hour boundary at or before the fetch; `fetched_at` is when the
    response actually arrived. The 24h-ago fields are None when ApeWisdom has
    no prior reading for the ticker (never 0); `upvotes` is a net score, so it can
    be negative, and is None only on imported v1 rows that never carried it."""

    model_config = ConfigDict(frozen=True)

    polled_at: UtcDatetime
    ticker: str
    rank: PositiveInt
    mentions: NonNegativeInt
    upvotes: int | None = None
    rank_24h_ago: PositiveInt | None = None
    mentions_24h_ago: NonNegativeInt | None = None
    fetched_at: UtcDatetime
    origin: PopularityOrigin


class StoredDailyBar(BaseModel):
    """One stored daily candle (the row ingest builds from the vendor-edge
    rs_sources.schwab.DailyBar). `session_date` is the exchange session (Eastern)
    date; `fetched_at` stamps when the vendor answered and `adjusted` records
    whether the prices were split-adjusted as of that moment."""

    model_config = ConfigDict(frozen=True)

    symbol: str
    session_date: date
    open: float
    high: float
    low: float
    close: float
    volume: NonNegativeInt
    fetched_at: UtcDatetime
    adjusted: bool


class ReadingOrigin(StrEnum):
    """Where an intraday reading came from. Values are the DB enum values."""

    LIVE = "live"
    BACKFILLED = "backfilled"


class IntradayReading(BaseModel):
    """One stock's price and volume so far at one 15-minute mark of a session.
    `polled_at` is the mark, `quote_time` when the price was true. `previous_close`
    is the prior session's close, None when the source gave none. `suspected_split`
    marks a backfilled reading whose price or volume may be on another split basis than
    the stock's daily bars, so nothing is to fire on it.

    `volume` is what the source said. A live quote counts what a daily bar counts;
    five-minute bars hold less, so a backfilled reading carries `volume_scale`, that
    day's daily bar volume over its five-minute total, None when it could not be
    measured. Whatever sets a reading's volume beside daily bars takes `judged_volume`."""

    model_config = ConfigDict(frozen=True)

    polled_at: UtcDatetime
    symbol: str
    price: float
    previous_close: float | None = None
    volume: NonNegativeInt
    quote_time: UtcDatetime
    origin: ReadingOrigin
    suspected_split: bool = False
    volume_scale: PositiveFloat | None = None

    @model_validator(mode="after")
    def _live_is_never_scaled(self) -> Self:
        if self.origin is ReadingOrigin.LIVE and self.volume_scale is not None:
            raise ValueError("a live reading carries no volume_scale")
        return self

    @property
    def judged_volume(self) -> int | None:
        """The volume so far as a daily bar counts it, to judge by: a live reading's own,
        a backfilled one's scaled, and None for a backfilled one with no factor, which is
        not to be judged."""
        if self.origin is ReadingOrigin.LIVE:
            return self.volume
        return None if self.volume_scale is None else round(self.volume * self.volume_scale)


class BackfillStatus(StrEnum):
    """What the intraday backfill last made of a stock. Values are the DB enum values."""

    FILLED = "filled"
    EMPTY = "empty"


class IntradayBackfill(BaseModel):
    """The record of one stock's backfill: `through` is the last session it asked for,
    `requested_as` the spelling it asked Schwab under. A stock that failed has none."""

    model_config = ConfigDict(frozen=True)

    symbol: str
    status: BackfillStatus
    through: date
    requested_as: str
    attempted_at: UtcDatetime


class IntradayPoll(BaseModel):
    """The record of one poll: how many stocks were asked, read and failed. A stock
    asked and neither read nor failed is one the source does not know."""

    model_config = ConfigDict(frozen=True)

    polled_at: UtcDatetime
    asked: NonNegativeInt
    read: NonNegativeInt
    failed: NonNegativeInt
    completed_at: UtcDatetime


class UnpricedSymbol(BaseModel):
    """A symbol the price vendor cannot price, kept so its cases are counted as
    unpriced and it is retried slowly instead of in a hot loop. `requested_as` is
    the spelling the vendor was last asked under."""

    model_config = ConfigDict(frozen=True)

    symbol: str
    first_seen: UtcDatetime
    last_attempt: UtcDatetime
    reason: str
    requested_as: str


class Outcome(BaseModel):
    """What one case did at one horizon. A case is the first candidate of a Trigger
    version on a stock on an Eastern day; `case_at` is its post (or its hit when it
    was not posted) and `live` says the live poll stored a candidate for it, as
    against a hit replayed from history. Entry is the open of the `entry_session`,
    the exit the close of the `exit_session`; returns are fractions (0.01 is one
    percentage point) and excess is the stock's less SPY's. `move_multiple` is the
    absolute excess over the stock's typical move and is None, with the typical
    move, when its history was too short. `ordinary_share` is the share of the
    stock's own windows that year that moved 2x typical or more. `kind` is the kind of
    the hit the case is timed by, "" for a Trigger with one Track record."""

    model_config = ConfigDict(frozen=True)

    trigger: str
    rule_version: str
    symbol: str
    day: date
    horizon: PositiveInt
    case_at: UtcDatetime
    hit_at: UtcDatetime
    live: bool
    entry_session: date
    exit_session: date
    stock_return: float
    benchmark_return: float
    excess_return: float
    typical_move: float | None = None
    move_multiple: float | None = None
    ordinary_share: float | None = None
    kind: str = ""


class Announcement(BaseModel):
    """A stock's posted Alert, or posted reply, of one Trigger: its Eastern day, the rule
    version that fired, when it was triggered and when it posted. `fired` holds the
    sub-rules its payload names (a reply may name none)."""

    model_config = ConfigDict(frozen=True)

    day: date
    rule_version: str | None = None
    triggered_at: UtcDatetime
    posted_at: UtcDatetime
    reply: bool = False
    fired: tuple[str, ...] = ()


# A Track record says "too few cases" below this many Outcomes at a horizon.
TOO_FEW_CASES_BELOW = 30


class TrackRecord(BaseModel):
    """A Trigger version's Outcomes summarised at one horizon. `cases` and `live_cases`
    count every case, matured or not; the rest count this horizon: `outcomes` the
    measured ones, `unpriced` the matured ones with a missing bar, `split_excluded`
    the matured ones left out because unadjusted bars held what looks like a split,
    `no_move_size` the measured ones whose history was too short. The shares and
    medians are None when nothing backs them: `share_at_2x`, `ordinary_share` and
    `median_multiple` over the Outcomes with a move size, `median_excess` over all.

    `kind` is "" for a Trigger with one Track record; Volume surge has one per
    `VolumeKind`. The rest-of-day values are the same on every horizon's row, and empty
    for a Trigger that has none: how many cases were priced from the first reading after
    the hit to that day's last, the median of their excess over SPY and the share that
    beat it.

    `case_sizes` and `ordinary_sizes` are the spreads of move sizes behind `share_at_2x` and
    `ordinary_share`, a share for each of `rs_analysis.outcomes`'s bins; None where the share is,
    and for a row last measured before spreads were stored."""

    model_config = ConfigDict(frozen=True)

    trigger: str
    rule_version: str
    horizon: PositiveInt
    computed_at: UtcDatetime
    cases: NonNegativeInt
    live_cases: NonNegativeInt
    outcomes: NonNegativeInt
    unpriced: NonNegativeInt = 0
    split_excluded: NonNegativeInt = 0
    no_move_size: NonNegativeInt = 0
    share_at_2x: float | None = None
    ordinary_share: float | None = None
    median_multiple: float | None = None
    median_excess: float | None = None
    kind: str = ""
    rest_of_day_cases: NonNegativeInt = 0
    rest_of_day_median_excess: float | None = None
    rest_of_day_share_beating: float | None = None
    case_sizes: tuple[float, ...] | None = None
    ordinary_sizes: tuple[float, ...] | None = None

    @property
    def sized_outcomes(self) -> int:
        """The Outcomes with a move size."""
        return self.outcomes - self.no_move_size

    @property
    def too_few_cases(self) -> bool:
        """Too few Outcomes at this horizon to show anything but the count."""
        return self.outcomes < TOO_FEW_CASES_BELOW

    @property
    def too_few_move_sizes(self) -> bool:
        """Too few Outcomes with a move size to show the shares and the median multiple,
        which rest on those alone; the median excess rests on every Outcome."""
        return self.sized_outcomes < TOO_FEW_CASES_BELOW


class AuthRequestState(StrEnum):
    """Lifecycle of a Schwab re-auth request. Values are the DB enum values.

    requested -> url_ready (ingest filled the auth URL) -> callback_received (the
    bot stored the pasted callback URL) -> done | failed (ingest exchanged the
    code); any non-terminal state can become expired."""

    REQUESTED = "requested"
    URL_READY = "url_ready"
    CALLBACK_RECEIVED = "callback_received"
    DONE = "done"
    FAILED = "failed"
    EXPIRED = "expired"


class SchwabAuthRequest(BaseModel):
    """One `/setup schwab` request, shared between the bot and ingest."""

    model_config = ConfigDict(frozen=True)

    id: int
    created_at: UtcDatetime
    requested_by: int
    state: AuthRequestState
    auth_url: str | None = None
    callback_url: str | None = None
    error: str | None = None
    completed_at: UtcDatetime | None = None
