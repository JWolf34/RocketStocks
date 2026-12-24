"""Paper trades: a member's request to trade, the fill of one, and what happened to it later.

A request is settled once, as filled, refused or cancelled; one placed while the market is
closed waits first. Fills, splits and closed positions are the record an account is worked out
from, so they are never changed. A stock that may have split is on hold until that is settled.
"""

from datetime import date, datetime, timedelta
from decimal import Decimal
from enum import StrEnum

from pydantic import BaseModel, ConfigDict, PositiveInt

from rs_domain._types import UtcDatetime
from rs_domain.days import eastern_day_start

# A stock that last traded longer ago than this cannot be traded (most halts).
MAX_TRADE_AGE = timedelta(minutes=15)
# A stock that this many stored Universe snapshots in a row do not list is closed to its holders.
SNAPSHOTS_MISSING_TO_CLOSE = 5


class TradeSide(StrEnum):
    BUY = "buy"
    SELL = "sell"


class TradeState(StrEnum):
    REQUESTED = "requested"
    WAITING = "waiting"  # placed while the market was closed; fills at the next open
    FILLED = "filled"
    REFUSED = "refused"
    CANCELLED = "cancelled"  # it can never fill


class PaperView(StrEnum):
    """What a member can open to see where paper trading stands."""

    POSITIONS = "positions"
    LEADERBOARD = "leaderboard"


class TradeRefusal(StrEnum):
    UNKNOWN_STOCK = "unknown_stock"
    NOT_ENOUGH_CASH = "not_enough_cash"
    NOT_ENOUGH_SHARES = "not_enough_shares"
    NO_QUOTE = "no_quote"  # Schwab does not know the stock
    NO_STORED_PRICE = "no_stored_price"  # nothing to judge a waiting buy by
    STALE_PRICE = "stale_price"
    ON_HOLD = "on_hold"  # it may have split, which is not yet settled
    NOT_TRADED_TODAY = "not_traded_today"
    SCHWAB_FAILING = "schwab_failing"
    SCHWAB_SIGNED_OUT = "schwab_signed_out"


class RefusalFacts(BaseModel):
    """What a refusal's wording needs; each refusal fills only its own."""

    model_config = ConfigDict(frozen=True)

    cost: Decimal | None = None
    cash: Decimal | None = None  # free to spend
    set_aside: Decimal | None = None  # cash held for waiting buys
    shares_held: int | None = None
    shares_set_aside: int | None = None  # held for waiting sells
    traded_at: UtcDatetime | None = None  # the price's moment, unless a daily close,
    price_day: date | None = None  # and, for a cost, its session


class PaperTradeRequest(BaseModel):
    """`shares` is None for a sell of everything held, until it waits. A waiting trade has
    `opens_at`, the open it waits for, and a waiting buy `set_aside`, the cash held for it, worked
    out at a price of the session `price_day`, true at `price_at` unless a daily close."""

    model_config = ConfigDict(frozen=True)

    id: int
    player_id: int
    requested_at: UtcDatetime
    symbol: str
    side: TradeSide
    shares: PositiveInt | None
    state: TradeState
    refusal: TradeRefusal | None = None
    facts: RefusalFacts = RefusalFacts()
    settled_at: UtcDatetime | None = None
    opens_at: UtcDatetime | None = None
    set_aside: Decimal | None = None
    price_day: date | None = None
    price_at: UtcDatetime | None = None


class PaperFill(BaseModel):
    """One filled trade. `price` is the stock's last trade, made at `traded_at`. `spy_price`
    is SPY's last trade, kept with the fill that opened the account only."""

    model_config = ConfigDict(frozen=True)

    request_id: int
    player_id: int
    symbol: str
    side: TradeSide
    shares: PositiveInt
    price: Decimal
    traded_at: UtcDatetime
    filled_at: UtcDatetime
    spy_price: Decimal | None = None


class ClosedPosition(BaseModel):
    """One player's holding of a stock that left the listings, paid out in cash at the last
    stored `price`. `price_day` is that price's session, and `price_at` the moment it was
    true, None for a daily close."""

    model_config = ConfigDict(frozen=True)

    player_id: int
    symbol: str
    shares: PositiveInt
    price: Decimal
    price_day: date
    price_at: UtcDatetime | None = None
    closed_at: UtcDatetime


class PaperSplit(BaseModel):
    """A stock's split, which corrects whatever any account held of it before `day`, the first
    session at the new price: `old_shares` become `new_shares`. A part share left over is paid
    out in cash at `price`, what one new share was worth before the split."""

    model_config = ConfigDict(frozen=True)

    symbol: str
    day: date
    new_shares: PositiveInt
    old_shares: PositiveInt
    price: Decimal
    recorded_at: UtcDatetime | None = None  # None until it is stored

    @property
    def at(self) -> datetime:
        """When it takes effect: before anything made on `day`, which is at the new price."""
        return eastern_day_start(self.day)

    def convert(self, shares: int) -> tuple[int, Decimal]:
        """The whole shares that `shares` held before become, and the cash for the part share."""
        whole, part = divmod(shares * self.new_shares, self.old_shares)
        return whole, self.price * part / self.old_shares

    def restate(self, price: Decimal) -> Decimal:
        """A price of one share before, as the price of one share after."""
        return price * self.old_shares / self.new_shares


class SplitHold(BaseModel):
    """A stock on hold because it may have split: it cannot be traded and is valued at `price`,
    its close of `price_day`, the last before `day`, the session that raised the suspicion."""

    model_config = ConfigDict(frozen=True)

    symbol: str
    day: date
    price: Decimal
    price_day: date


# What an account is worked out from.
AccountEvent = PaperFill | ClosedPosition | PaperSplit


def happened_at(event: AccountEvent) -> datetime:
    """Where `event` stands in an account's record."""
    match event:
        case PaperFill():
            return event.filled_at
        case ClosedPosition():
            return event.closed_at
        case PaperSplit():
            return event.at


class NoticeKind(StrEnum):
    """What happened to an account without the player asking."""

    WAITING_FILLED = "waiting_filled"
    WAITING_NOT_ENOUGH_CASH = "waiting_not_enough_cash"
    WAITING_NOT_ENOUGH_SHARES = "waiting_not_enough_shares"
    WAITING_NO_PRICE = "waiting_no_price"  # none before the close
    WAITING_NOT_LISTED = "waiting_not_listed"  # the stock left the listings
    POSITION_CLOSED = "position_closed"  # for the same reason
    SPLIT = "split"  # a holding, waiting trades or both were corrected for a split


class SplitTrade(BaseModel):
    """A waiting trade a split corrected: `shares` became `shares_after`, and it was cancelled
    if that is none."""

    model_config = ConfigDict(frozen=True)

    side: TradeSide
    shares: int
    shares_after: int


class NoticeFacts(BaseModel):
    """What a notice's wording needs; each kind fills only its own."""

    model_config = ConfigDict(frozen=True)

    side: TradeSide | None = None
    shares: int | None = None
    price: Decimal | None = None
    traded_at: UtcDatetime | None = None
    short_by: Decimal | None = None
    price_day: date | None = None  # a closed position's price: its session,
    price_at: UtcDatetime | None = None  # and its moment, unless a daily close
    waiting_cancelled: bool | None = None  # waiting trades in the stock went with it
    new_shares: int | None = None  # a split's ratio,
    old_shares: int | None = None  # new shares for old,
    shares_after: int | None = None  # what `shares` became,
    cash: Decimal | None = None  # and what was paid for a part share
    waiting: tuple[SplitTrade, ...] = ()  # the waiting trades the split corrected


class PaperNotice(BaseModel):
    """One change a player is told of by direct message and in their positions."""

    model_config = ConfigDict(frozen=True)

    id: int
    player_id: int
    kind: NoticeKind
    symbol: str
    happened_at: UtcDatetime
    facts: NoticeFacts = NoticeFacts()
