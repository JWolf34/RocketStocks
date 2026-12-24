"""The account maths of paper trading: an account worked out from its record of fills, splits
and closed positions.

Money is exact: every amount is a Decimal, and no cash is ever rounded.
"""

from collections.abc import Iterable, Mapping, Sequence
from dataclasses import dataclass, replace
from datetime import date, datetime, time
from decimal import Decimal
from enum import StrEnum

from rs_domain import (
    BENCHMARK,
    EASTERN,
    AccountEvent,
    ClosedPosition,
    IntradayReading,
    PaperFill,
    PaperSplit,
    PaperTradeRequest,
    SplitHold,
    StoredDailyBar,
    TradeSide,
    eastern_day,
)

STARTING_CASH = Decimal(10_000)


@dataclass(frozen=True)
class Holding:
    shares: int
    average_price: Decimal  # of the shares still held; a sell does not change it


@dataclass(frozen=True)
class Account:
    cash: Decimal
    holdings: Mapping[str, Holding]
    spy_start: Decimal | None = None  # SPY's price as the account opened, restated for its splits

    def shares_of(self, symbol: str) -> int:
        holding = self.holdings.get(symbol)
        return 0 if holding is None else holding.shares


def rebuild_account(record: Iterable[AccountEvent]) -> Account:
    """The account after `record`, its events in the order they were made; with none, the
    starting cash and nothing held."""
    cash = STARTING_CASH
    holdings: dict[str, Holding] = {}
    spy_start = None
    opened = False
    for event in record:
        if isinstance(event, PaperSplit):
            if event.symbol == BENCHMARK and spy_start is not None:
                spy_start = event.restate(spy_start)
            if (before := holdings.pop(event.symbol, None)) is not None:
                shares, part_share_cash = event.convert(before.shares)
                cash += part_share_cash
                if shares:
                    holdings[event.symbol] = Holding(shares, event.restate(before.average_price))
            continue
        held = holdings.get(event.symbol, Holding(0, Decimal(0)))
        if isinstance(event, ClosedPosition):
            # It pays out as a sale would, and nothing of the position is left.
            cash += event.price * event.shares
            holdings.pop(event.symbol, None)
            continue
        # Only the fill that opens the account is compared with SPY.
        if not opened:
            spy_start, opened = event.spy_price, True
        if event.side is TradeSide.BUY:
            amount = event.price * event.shares
            cash -= amount
            shares = held.shares + event.shares
            holdings[event.symbol] = Holding(shares, (held.average_price * held.shares + amount) / shares)
        else:
            # A sale made at a split's new price before the holding was corrected can be of more
            # shares than the correction leaves. It pays for those left and no more.
            sold = min(event.shares, held.shares)
            cash += event.price * sold
            shares = held.shares - sold
            if shares:
                holdings[event.symbol] = Holding(shares, held.average_price)
            else:
                holdings.pop(event.symbol, None)
    return Account(cash, holdings, spy_start)


def latest_fills(record: Iterable[AccountEvent]) -> dict[str, PaperFill]:
    """The last fill of each stock in `record`, its price restated for any split since."""
    latest: dict[str, PaperFill] = {}
    for event in record:
        if isinstance(event, PaperFill):
            latest[event.symbol] = event
        elif isinstance(event, PaperSplit) and (fill := latest.get(event.symbol)) is not None:
            latest[event.symbol] = fill.model_copy(update={"price": event.restate(fill.price)})
    return latest


def cash_set_aside(waiting: Iterable[PaperTradeRequest]) -> Decimal:
    """The cash held for the waiting buys among `waiting`."""
    return sum((trade.set_aside for trade in waiting if trade.set_aside is not None), Decimal(0))


def shares_set_aside(waiting: Iterable[PaperTradeRequest], symbol: str) -> int:
    """The shares of `symbol` held for the waiting sells among `waiting`."""
    return sum(
        trade.shares or 0 for trade in waiting if trade.side is TradeSide.SELL and trade.symbol == symbol
    )


def account_value(account: Account, prices: Mapping[str, Decimal]) -> Decimal:
    """Cash plus every holding at its price; `prices` has one for each stock held."""
    return account.cash + sum(
        (prices[symbol] * holding.shares for symbol, holding in account.holdings.items()), Decimal(0)
    )


def account_return(value: Decimal) -> Decimal:
    """The return of an account worth `value`, as a fraction of the starting cash."""
    return value / STARTING_CASH - 1


class PriceSource(StrEnum):
    READING = "reading"  # an intraday reading
    CLOSE = "close"  # a daily close
    FILL = "fill"  # the player's own fill


@dataclass(frozen=True)
class HeldPrice:
    """The price a holding is valued at. `day` is its session, and `at` the moment it was
    true, None for a daily close."""

    amount: Decimal
    source: PriceSource
    day: date
    at: datetime | None
    old: bool = False  # from an earlier session than the market's latest
    unstored: bool = False  # no reading or daily close of the stock is stored
    on_hold: bool = False  # the stock may have split, so this is its last good price


def market_price(reading: IntradayReading | None, close: StoredDailyBar | None) -> HeldPrice | None:
    """A stock's last stored price: its latest reading, or its latest daily close when that
    is of the reading's session or a later one. None when neither is stored."""
    price = None
    # The vendor's price keeps the digits it was sent with.
    if reading is not None:
        day = eastern_day(reading.quote_time)
        price = HeldPrice(Decimal(str(reading.price)), PriceSource.READING, day, reading.quote_time)
    if close is not None and (price is None or close.session_date >= price.day):
        price = HeldPrice(Decimal(str(close.close)), PriceSource.CLOSE, close.session_date, None)
    return price


def held_price(
    fill: PaperFill,
    reading: IntradayReading | None,
    close: StoredDailyBar | None,
    market_day: date | None,
) -> HeldPrice:
    """The latest price of a stock: its last stored price, or the player's latest `fill` of
    it when that is newer."""
    market = market_price(reading, close)
    held = market
    # A close is newer than any fill of its own session; a reading only than the fills before it.
    if held is None or (eastern_day(fill.traded_at) > held.day if held.at is None else fill.traded_at > held.at):
        held = HeldPrice(fill.price, PriceSource.FILL, eastern_day(fill.traded_at), fill.traded_at)
    old = market_day is not None and held.day < market_day
    return replace(held, old=old, unstored=market is None)


def good_price(hold: SplitHold, market_day: date | None = None) -> HeldPrice:
    """What a stock on hold is valued at: its close before the suspicion."""
    old = market_day is not None and hold.price_day < market_day
    return HeldPrice(hold.price, PriceSource.CLOSE, hold.price_day, None, old=old, on_hold=True)


def _priced(
    fill: PaperFill,
    readings: Mapping[str, IntradayReading],
    closes: Mapping[str, StoredDailyBar],
    market_day: date | None,
    holds: Mapping[str, SplitHold],
) -> HeldPrice:
    """The price of `fill`'s stock: while it is on hold, the last good one."""
    if (hold := holds.get(fill.symbol)) is not None:
        return good_price(hold, market_day)
    return held_price(fill, readings.get(fill.symbol), closes.get(fill.symbol), market_day)


def price_age(price: HeldPrice) -> tuple[date, time]:
    """Sorts prices oldest first; a daily close is the last of its session."""
    return price.day, time.max if price.at is None else price.at.astimezone(EASTERN).time()


@dataclass(frozen=True)
class ValuedHolding:
    symbol: str
    shares: int
    average_price: Decimal
    price: HeldPrice

    @property
    def value(self) -> Decimal:
        return self.price.amount * self.shares

    @property
    def gain(self) -> Decimal:
        return (self.price.amount - self.average_price) * self.shares

    @property
    def gain_share(self) -> Decimal:
        """The gain as a fraction of what the shares cost."""
        return self.price.amount / self.average_price - 1


@dataclass(frozen=True)
class ValuedAccount:
    """An account at the latest prices, its holdings the largest first."""

    cash: Decimal
    value: Decimal
    holdings: tuple[ValuedHolding, ...]
    spy_start: Decimal | None = None

    @property
    def oldest_price(self) -> HeldPrice | None:
        """The oldest price any holding is valued at."""
        return min((holding.price for holding in self.holdings), key=price_age, default=None)


def value_account(
    record: Sequence[AccountEvent],
    readings: Mapping[str, IntradayReading],
    closes: Mapping[str, StoredDailyBar],
    market_day: date | None,
    holds: Mapping[str, SplitHold],
) -> ValuedAccount:
    """The account after `record`, its events in the order they were made, with each holding at
    the price `held_price` picks for it, or a stock in `holds` at its last good price."""
    account = rebuild_account(record)
    latest = latest_fills(record)
    prices = {
        symbol: _priced(latest[symbol], readings, closes, market_day, holds) for symbol in account.holdings
    }
    holdings = [
        ValuedHolding(symbol, holding.shares, holding.average_price, prices[symbol])
        for symbol, holding in account.holdings.items()
    ]
    value = account_value(account, {symbol: price.amount for symbol, price in prices.items()})
    ordered = tuple(sorted(holdings, key=lambda h: (-h.value, h.symbol)))
    return ValuedAccount(account.cash, value, ordered, account.spy_start)


@dataclass(frozen=True)
class SpyComparison:
    """An account's return less SPY's since its first fill, as a fraction, and the price
    SPY was taken at."""

    excess: Decimal
    price: HeldPrice


def against_spy(
    account: ValuedAccount,
    first_fill: PaperFill,
    readings: Mapping[str, IntradayReading],
    closes: Mapping[str, StoredDailyBar],
    market_day: date | None,
    holds: Mapping[str, SplitHold],
) -> SpyComparison | None:
    """`account` against SPY from `first_fill`, the one that opened it, with SPY priced as a
    holding is; None when SPY's price is missing: that fill stored none, or no reading or daily
    close of SPY is stored."""
    start = account.spy_start
    if start is None:
        return None
    # SPY's price at the opening stands where a holding's own fill would. It was quoted as the
    # account filled, which can be well after the stock's last trade.
    opening = first_fill.model_copy(
        update={"symbol": BENCHMARK, "price": start, "traded_at": first_fill.filled_at}
    )
    price = _priced(opening, readings, closes, market_day, holds)
    if price.unstored:
        return None
    return SpyComparison(account_return(account.value) - (price.amount / start - 1), price)
