"""Part of the rendering layer, beside `render`: what paper trading says in Discord.

The answers to `/trade`, the words of its cancel menus and of the Paper trade form, the line posted
for a fill, positions, the Leaderboard and what happened to an account without the player asking
(the direct message and the line in positions read the same). Commands, menus, views and delivery
workers only send what is composed here; the answers of `/setup channels` are in `channels`.
"""

from collections.abc import Sequence
from dataclasses import dataclass
from datetime import date, datetime, timedelta
from decimal import ROUND_CEILING, ROUND_FLOOR, ROUND_HALF_UP, Decimal
from itertools import batched

import discord

from rs_analysis.paper import (
    STARTING_CASH,
    HeldPrice,
    PriceSource,
    SpyComparison,
    ValuedAccount,
    ValuedHolding,
    account_return,
    cash_set_aside,
    price_age,
)
from rs_bot.render import (
    cents,
    clip,
    day_text,
    dollars,
    eastern_time,
    share_count,
    when,
)
from rs_bot.tickers import NOT_TRACKED
from rs_domain import (
    MAX_TRADE_AGE,
    NoticeFacts,
    NoticeKind,
    PaperFill,
    PaperNotice,
    PaperTradeRequest,
    TradeRefusal,
    TradeSide,
)

# A message takes 25 fields and 6,000 characters; this many holdings stay well inside both.
HOLDINGS_PER_MESSAGE = 20
# A description takes 4,096 characters; this many lines stay inside it.
LINES_PER_MESSAGE = 20
# Both keep a row near a phone's width, and a message of them inside Discord's 2,000 characters.
NAME_WIDTH = 12
PLAYERS_PER_MESSAGE = 15
# The characters that reorder the text after them.
BIDI_CONTROLS = dict.fromkeys(map(ord, "\u202a\u202b\u202c\u202d\u202e\u2066\u2067\u2068\u2069"))
FAILED = "The trade could not be placed. Try again later."
NO_ACCOUNT = (
    "You have no paper trading account yet. Your first filled trade opens one with "
    f"${STARTING_CASH:,} of pretend money: try `/trade buy`."
)
POSITIONS_READ_FAILED = "Your positions could not be read. Try again later."
POSITIONS_SHOW_FAILED = "I could not show all of your positions. Run /trade positions again to retry."
POSITIONS_SHARE_FAILED = "I could not share your positions here. Run /trade positions again to retry."
POSITIONS_SHARED_IN_PART = "Only part of your positions could be shared here."
NOBODY = "Nobody is on the Leaderboard yet. A player's first filled trade puts them on it: try `/trade buy`."
LEADERBOARD_READ_FAILED = "The Leaderboard could not be read. Try again later."
LEADERBOARD_SHOW_FAILED = "I could not show all of the Leaderboard. Run /trade leaderboard again to retry."
LEADERBOARD_SHARE_FAILED = "I could not share the Leaderboard here. Run /trade leaderboard again to retry."
LEADERBOARD_SHARED_IN_PART = "Only part of the Leaderboard could be shared here."
BAD_SHARES = "The number of shares must be a whole number above zero."
BAD_SELL_SHARES = "The number of shares must be a whole number above zero, or `all`."
CANCELLED = "The trade was not settled within a minute, so it was cancelled. It will not fill."
WAITING_CANCELLED = "The trade was cancelled. It will not fill. See /trade positions."
UNKNOWN_OUTCOME = (
    "I could not check on your trade. See /trade positions before you place it again: "
    "while the market is closed it may be waiting for the open."
)
CANCEL_PROMPT = "To cancel a waiting trade, choose it here."
CANCEL_FAILED = "I could not confirm the cancellation. Check /trade positions."
CANCEL_PLACEHOLDER = "Cancel a waiting trade"
# The Paper trade button's form.
FORM_SIDES = {TradeSide.BUY: "Buy", TradeSide.SELL: "Sell"}
FORM_SIDE_LABEL = "Buy or sell"
FORM_SHARES_LABEL = "Number of shares"
FORM_SHARES_HINT = "A whole number. A sell also takes all."


def signed_points(share: Decimal) -> str:
    """A difference of two fractions in percentage points, never "-0.0"."""
    return f"{share * 100:+z.1f}"


def signed_percent(share: Decimal) -> str:
    return f"{signed_points(share)}%"


def signed_money(amount: Decimal) -> str:
    """A gain or a loss to the cent; what rounds to nothing is never a loss."""
    rounded = amount.quantize(Decimal("0.01"), rounding=ROUND_HALF_UP)
    return f"{'-' if rounded < 0 else '+'}{cents(abs(rounded))}"


def _price_moment(day: date | None, at: datetime | None) -> str:
    """When a price was true: a moment as Discord shows it, a daily close as its date."""
    return f"close of {day_text(day)}" if at is None else f"as of {when(at)}"


def _as_of(price: HeldPrice) -> str:
    """As `_price_moment`, without the "as of" where the line has said as much."""
    return _price_moment(price.day, price.at).removeprefix("as of ")


def _priced_at(day: date | None, at: datetime | None) -> str:
    """The As-of time after a price, in brackets; nothing for a row stored without one."""
    return "" if day is None and at is None else f" ({_price_moment(day, at)})"


def trade_name(side: TradeSide, shares: int, symbol: str) -> str:
    return f"{side.value} of {shares:,} {symbol}"


def form_title(symbol: str) -> str:
    return f"Paper trade {symbol}"


def cancel_option_label(trade: PaperTradeRequest) -> str:
    return f"Cancel {trade_name(trade.side, trade.shares or 0, trade.symbol)}"


def cancel_prompt(waiting: int, offered: int) -> str:
    """What stands over the cancel menus, which offer at most `offered` of the `waiting` trades."""
    if waiting <= offered:
        return CANCEL_PROMPT
    return f"{CANCEL_PROMPT} Only the first {offered} are offered: run /trade positions again for the rest."


def _waiting_trade(facts: NoticeFacts, symbol: str) -> str:
    assert facts.side is not None and facts.shares is not None  # every waiting trade's notice
    return f"Your waiting {trade_name(facts.side, facts.shares, symbol)}"


def _closed_position(facts: NoticeFacts, symbol: str) -> str:
    assert facts.shares is not None and facts.price is not None and facts.price_day is not None
    as_of = _price_moment(facts.price_day, facts.price_at)
    text = (
        f"{symbol} is no longer listed, so your {share_count(facts.shares)} "
        f"{'was' if facts.shares == 1 else 'were'} closed at {dollars(facts.price)}, its last stored price ({as_of}). "
        f"You received {cents(facts.price * facts.shares, ROUND_FLOOR)} in cash."
    )
    if facts.waiting_cancelled:
        text += f" Any trade you had waiting in {symbol} was cancelled."
    return text


def _split(facts: NoticeFacts, symbol: str) -> str:
    """A split's one message: what was held, then each waiting trade it changed."""
    assert facts.new_shares is not None and facts.old_shares is not None  # every split's notice
    text = f"{symbol} split {facts.new_shares}-for-{facts.old_shares}."
    if facts.shares is not None:
        assert facts.shares_after is not None
        text += f" Your {share_count(facts.shares)} became {share_count(facts.shares_after)}."
    if facts.cash is not None:
        text += f" You received {cents(facts.cash, ROUND_FLOOR)} in cash for the part share."
    for trade in facts.waiting:
        name = f"Your waiting {trade_name(trade.side, trade.shares, symbol)}"
        if trade.shares_after:
            text += f" {name} is now for {share_count(trade.shares_after)}."
        else:
            text += f" {name} was cancelled: no whole share is left of it."
    return text


def notice_text(notice: PaperNotice) -> str:
    facts, symbol = notice.facts, notice.symbol
    match notice.kind:
        case NoticeKind.WAITING_FILLED:
            assert facts.shares is not None and facts.price is not None and facts.traded_at is not None
            return (
                f"{_waiting_trade(facts, symbol)} filled at {dollars(facts.price)}, {dollars(facts.price * facts.shares)} total "
                f"(last trade {when(facts.traded_at)})."
            )
        case NoticeKind.WAITING_NOT_ENOUGH_CASH:
            assert facts.shares is not None and facts.price is not None and facts.short_by is not None
            return (
                f"{_waiting_trade(facts, symbol)} was cancelled: at {dollars(facts.price)}"
                f"{_priced_at(None, facts.traded_at)} it costs "
                f"{cents(facts.price * facts.shares, ROUND_CEILING)}, "
                f"{cents(facts.short_by, ROUND_CEILING)} more than you had for it."
            )
        case NoticeKind.WAITING_NOT_ENOUGH_SHARES:
            return f"{_waiting_trade(facts, symbol)} was cancelled: you no longer hold enough {symbol}."
        case NoticeKind.WAITING_NOT_LISTED:
            return f"{_waiting_trade(facts, symbol)} was cancelled: {symbol} is no longer listed."
        case NoticeKind.POSITION_CLOSED:
            return _closed_position(facts, symbol)
        case NoticeKind.SPLIT:
            return _split(facts, symbol)
        case NoticeKind.WAITING_NO_PRICE:
            return f"{_waiting_trade(facts, symbol)} was cancelled: there was no price for {symbol} before the market closed."


def filled_text(fill: PaperFill) -> str:
    verb = "Bought" if fill.side is TradeSide.BUY else "Sold"
    return (
        f"{verb} {fill.shares:,} {fill.symbol} at {dollars(fill.price)}, "
        f"{dollars(fill.price * fill.shares)} total (last trade {eastern_time(fill.traded_at)})."
    )


def posted_text(name: str, fill: PaperFill) -> str:
    """The line posted for everyone when a trade fills."""
    verb = "bought" if fill.side is TradeSide.BUY else "sold"
    name = discord.utils.escape_markdown(name)
    return (
        f"{name} {verb} {fill.shares:,} {fill.symbol} at {dollars(fill.price)} "
        f"({eastern_time(fill.traded_at)})"
    )


def refused_text(request: PaperTradeRequest) -> str:
    symbol, facts = request.symbol, request.facts
    match request.refusal:
        case TradeRefusal.UNKNOWN_STOCK:
            return NOT_TRACKED
        case TradeRefusal.NOT_ENOUGH_CASH:
            assert facts.cost is not None and facts.cash is not None
            # A cost rounds up and cash down, so it never reads as though the cash would have covered it.
            cost, cash = cents(facts.cost, ROUND_CEILING), cents(facts.cash, ROUND_FLOOR)
            cost += _priced_at(facts.price_day, facts.traded_at)
            if facts.set_aside:
                aside = cents(facts.set_aside, ROUND_CEILING)
                return (
                    f"Not enough cash: that costs {cost} and you have {cash} free "
                    f"({aside} is set aside for waiting trades)."
                )
            return f"Not enough cash: that costs {cost} and you have {cash}."
        case TradeRefusal.NOT_ENOUGH_SHARES:
            if not facts.shares_held:
                return f"You hold no {symbol}."
            held = f"Not enough shares: you have {share_count(facts.shares_held)} of {symbol}"
            if facts.shares_set_aside:
                return f"{held}, {facts.shares_set_aside:,} of them set aside for a waiting sell."
            return f"{held}."
        case TradeRefusal.NO_STORED_PRICE:
            return (
                f"There is no stored price for {symbol} yet, so a buy cannot wait for the open. "
                "Try again while the market is open."
            )
        case TradeRefusal.NO_QUOTE:
            return f"Schwab has no quote for {symbol}, so it cannot be traded."
        case TradeRefusal.STALE_PRICE:
            last = "" if facts.traded_at is None else f" It last traded {when(facts.traded_at)}."
            minutes = MAX_TRADE_AGE // timedelta(minutes=1)
            return f"{symbol} has not traded in the last {minutes} minutes, so it cannot be traded right now.{last}"
        case TradeRefusal.ON_HOLD:
            return (
                f"{symbol} is on hold: its price looks like it may reflect a stock split, so it cannot be traded "
                "until that is settled, usually the same evening."
            )
        case TradeRefusal.NOT_TRADED_TODAY:
            return f"{symbol} has not traded since the market opened, so it cannot be traded yet."
        case TradeRefusal.SCHWAB_FAILING:
            return "Schwab did not give a usable quote, so nothing was traded. Try again in a moment."
        case TradeRefusal.SCHWAB_SIGNED_OUT:
            return "Schwab is signed out, so nothing can be traded until the operator signs in again."
        case None:
            return FAILED


def set_aside_text(trade: PaperTradeRequest) -> str:
    """What a waiting trade holds back."""
    assert trade.shares is not None  # set as it began to wait
    if trade.side is TradeSide.SELL:
        return f"{share_count(trade.shares)} set aside"
    assert trade.set_aside is not None
    return f"{cents(trade.set_aside, ROUND_CEILING)} set aside"


def waiting_line(trade: PaperTradeRequest, on_hold: bool) -> str:
    assert trade.shares is not None and trade.opens_at is not None
    name = trade_name(trade.side, trade.shares, trade.symbol)
    awaits = f"on hold, {trade.symbol} may have split" if on_hold else f"for the open {when(trade.opens_at)}"
    return f"{name[0].upper()}{name[1:]} · {set_aside_text(trade)} · {awaits}"


def waiting_answer(trade: PaperTradeRequest) -> str:
    """What a member is told as their trade begins to wait."""
    assert trade.shares is not None and trade.opens_at is not None
    name = trade_name(trade.side, trade.shares, trade.symbol)
    if trade.side is TradeSide.BUY:
        assert trade.set_aside is not None
        held = (
            f"{set_aside_text(trade)} at the last stored price, {dollars(trade.set_aside / trade.shares)} a share"
            f"{_priced_at(trade.price_day, trade.price_at)}"
        )
    else:
        held = f"{set_aside_text(trade)}, and you can spend the proceeds once it fills"
    return (
        f"The market is closed, so your {name} is waiting. It fills at the next open, "
        f"{when(trade.opens_at)}.\n{held[0].upper()}{held[1:]}. See or cancel it with `/trade positions`."
    )


def cancel_answer(trade: PaperTradeRequest, cancelled: bool, fill: PaperFill | None) -> str:
    """Where a waiting trade the player asked to cancel stands: `cancelled` when that did it,
    else `fill` when it had filled."""
    assert trade.shares is not None  # set as it began to wait
    name = trade_name(trade.side, trade.shares, trade.symbol)
    if cancelled:
        return f"Cancelled your waiting {name}. It will not fill."
    # It waited when it was offered, so what did not fill it cancelled it.
    if fill is not None:
        at = _priced_at(None, fill.traded_at)
        return f"Too late: your waiting {name} had already filled at {dollars(fill.price)}{at}."
    return f"Your waiting {name} was already cancelled."


@dataclass(frozen=True)
class Positions:
    account: ValuedAccount
    waiting: list[PaperTradeRequest]  # in the order placed
    changes: list[PaperNotice]  # the newest first
    on_hold: frozenset[str] = frozenset()  # the stocks that may have split


def _kept_at(price: HeldPrice) -> str:
    """What a stock on hold keeps its value at: its close, or the player's fill price."""
    moment = _price_moment(price.day, price.at)
    return f"the {moment}" if price.source is PriceSource.CLOSE else f"your fill price, {moment}"


def _hold_line(holding: ValuedHolding) -> str:
    """The As-of line of a holding on hold with shares from both sides of the day that raised it."""
    newer, count = holding.newer_price, holding.newer_shares
    assert newer is not None
    return (
        f"On hold, it may have split: it cannot be traded. {share_count(count)} bought after the "
        f"{_price_moment(holding.price.day, None)} {'keeps its' if count == 1 else 'keep their'} value at your "
        f"fill price of {dollars(newer.amount)} ({_price_moment(newer.day, newer.at)}), the rest at that close"
    )


def _price_time(price: HeldPrice) -> str:
    """A holding's As-of line, saying when the price is the player's own, old or the only one,
    or why the stock is on hold."""
    if price.on_hold:
        return f"On hold, it may have split: it cannot be traded and keeps its value at {_kept_at(price)}"
    text = _price_moment(price.day, price.at)
    if price.source is PriceSource.FILL:
        text = f"your fill price, {text}"
        if price.unstored:
            text = f"no market price stored yet, so {text}"
    if price.old:
        text = f"old price: {text}"
    return text[0].upper() + text[1:]


def _holding_field(holding: ValuedHolding) -> tuple[str, str]:
    lines = [
        f"Value {cents(holding.value)}",
        f"Gain {signed_money(holding.gain)} ({signed_percent(holding.gain_share)})",
        f"Average {dollars(holding.average_price)}, price {dollars(holding.price.amount)}",
        _price_time(holding.price) if holding.newer_price is None else _hold_line(holding),
    ]
    return f"{holding.symbol} · {share_count(holding.shares)}", "\n".join(lines)


def _summary(account: ValuedAccount, set_aside: Decimal) -> str:
    # Both rounded down: cash never reads as more than there is to spend, nor as more than the value.
    lines = [
        f"Account value **{cents(account.value, ROUND_FLOOR)}** ({signed_percent(account_return(account.value))})",
        f"Cash {cents(account.cash, ROUND_FLOOR)}",
    ]
    if set_aside:
        lines.append(
            f"Set aside for waiting buys {cents(set_aside, ROUND_CEILING)}, "
            f"leaving {cents(account.cash - set_aside, ROUND_FLOOR)} free"
        )
    oldest = account.oldest_price
    if oldest:
        lines.append(f"Oldest price used: {_as_of(oldest)}")
    else:
        lines.append("You hold no stocks.")
    return "\n".join(lines)


def _listed(title: str, lines: Sequence[str]) -> list[discord.Embed]:
    return [
        discord.Embed(title=f"{title} (continued)" if number else title, description="\n".join(page))
        for number, page in enumerate(batched(lines, LINES_PER_MESSAGE, strict=False))
    ]


def positions_embeds(positions: Positions) -> list[discord.Embed]:
    """The positions as the messages that show them: the account with one field per holding,
    then the waiting trades and the recent changes, where there are any."""
    account = positions.account
    embeds = [discord.Embed(title="Positions", description=_summary(account, cash_set_aside(positions.waiting)))]
    for number, page in enumerate(batched(account.holdings, HOLDINGS_PER_MESSAGE, strict=False)):
        if number:
            embeds.append(discord.Embed(title="Positions (continued)"))
        for holding in page:
            name, value = _holding_field(holding)
            embeds[-1].add_field(name=name, value=value, inline=False)
    waiting = [waiting_line(trade, trade.symbol in positions.on_hold) for trade in positions.waiting]
    embeds += _listed("Waiting trades", waiting)
    changes = [f"{when(change.happened_at)}: {notice_text(change)}" for change in positions.changes]
    embeds += _listed("Last 7 days", changes)
    return embeds


@dataclass(frozen=True)
class Standing:
    """One player's row."""

    name: str
    account: ValuedAccount
    spy: SpyComparison | None


def _moment(price: HeldPrice, today: date) -> str:
    """When a price was true, in words; a moment of today needs no date."""
    if price.at is None:
        return f"close of {day_text(price.day)}"
    if price.day == today:
        return eastern_time(price.at)
    return f"{day_text(price.day)}, {eastern_time(price.at)}"


def _leaderboard_as_of(standings: Sequence[Standing], today: date) -> str:
    """The oldest price used from the latest session, or of all when none is from it; an
    account using an older one says so on its own row."""
    prices = [holding.price for row in standings for holding in row.account.holdings]
    prices += [row.spy.price for row in standings if row.spy]
    if not prices:
        return ""
    oldest = min([p for p in prices if not p.old] or prices, key=price_age)
    return f" (as of {_moment(oldest, today)})"


def _shown_name(name: str) -> str:
    """A name that fits its column, cannot close the code block around it and carries no control
    that reorders its row."""
    return clip(name.translate(BIDI_CONTROLS).replace("`", "'"), NAME_WIDTH)


def _held_spy(prices: Sequence[HeldPrice], today: date) -> str:
    """What vs SPY is measured with while SPY is on hold: its last good close, and for an
    account opened since the hold was raised, the SPY price it opened at."""
    close = next((price for price in prices if price.source is PriceSource.CLOSE), None)
    starts = sorted((price for price in prices if price.source is PriceSource.FILL), key=price_age)
    uses = [] if close is None else [f"the {_moment(close, today)}"]
    if starts:
        first, last = _moment(starts[0], today), _moment(starts[-1], today)
        times = first if first == last else f"{first} to {last}"
        whose = "SPY's price" if close is None else "for accounts started since then, SPY's price"
        uses.append(f"{whose} as each account started ({times})")
    return ", and ".join(uses)


def leaderboard_pages(standings: Sequence[Standing], today: date) -> list[str]:
    """The ranked `standings` as the messages that show them."""
    names = [_shown_name(row.name) for row in standings]
    # Rounded down, so a value never reads as more than it is.
    values = [f"${row.account.value.quantize(Decimal(1), ROUND_FLOOR):,}" for row in standings]
    returns = [signed_percent(account_return(row.account.value)) for row in standings]
    ranks = len(str(len(standings)))
    name_width, value_width, return_width = (max(map(len, column)) for column in (names, values, returns))
    lines = []
    for rank, (row, name, value, change) in enumerate(zip(standings, names, values, returns, strict=True), 1):
        versus = "no price" if row.spy is None else signed_points(row.spy.excess)
        line = (
            f"{rank:<{ranks}}  {name:<{name_width}}  {value:>{value_width}}  "
            f"{change:>{return_width}}  vs SPY {versus}"
        )
        if held := sorted(h.symbol for h in row.account.holdings if h.price.on_hold):
            line += f"\n{'':<{ranks}}  on hold, may have split: {', '.join(held)}"
        # A stock on hold has been said already.
        priced = (h.price for h in row.account.holdings if not h.price.on_hold)
        oldest = min(priced, key=price_age, default=None)
        if oldest is not None and oldest.old:
            line += f"\n{'':<{ranks}}  old price: {_moment(oldest, today)}"
        lines.append(line)
    title = f"**Leaderboard**{_leaderboard_as_of(standings, today)}"
    # SPY is one stock for every row, so it is said once.
    spy = [row.spy.price for row in standings if row.spy]
    old_spy = [price for price in spy if price.old]
    if held_spy := [price for price in spy if price.on_hold]:
        title += f"\nSPY is on hold, it may have split: vs SPY uses {_held_spy(held_spy, today)}"
    elif old_spy:
        title += f"\nSPY's price is old: {_moment(min(old_spy, key=price_age), today)}"
    pages = ["```\n" + "\n".join(page) + "\n```" for page in batched(lines, PLAYERS_PER_MESSAGE, strict=False)]
    return [f"{title}\n{pages[0]}", *pages[1:]]
