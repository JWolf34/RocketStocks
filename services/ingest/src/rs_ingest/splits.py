"""splits: how a stock that may have split is noticed, and how one that did is told apart.

Every quote for a fill, and every intraday reading of a held stock, is judged against the close
stored for the session before; a stock it looks to have split is put on hold. The evening's
bars pass settles each hold, from the stored history against a fresh one, and a split it finds
corrects the accounts that held the stock and the trades that were waiting on it.
"""

import logging
import math
from collections.abc import Iterable, Mapping, Sequence
from datetime import date, datetime, timedelta
from decimal import Decimal
from typing import Protocol

from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from rs_analysis.paper import rebuild_account
from rs_analysis.splits import CLOSE_TOLERANCE, SplitRatio, split_ratio, split_signs
from rs_domain import (
    BENCHMARK,
    AccountEvent,
    NoticeFacts,
    NoticeKind,
    PaperSplit,
    SplitHold,
    StoredDailyBar,
    TradingCalendar,
    eastern_day,
    eastern_day_start,
    happened_at,
)
from rs_ingest.sessions import SESSION_SEARCH, last_settled_session, previous_session
from rs_observability import notify_ops
from rs_persistence import (
    DailyBarRepository,
    IntradayRepository,
    PaperNoticeRepository,
    PaperSplitRepository,
    PaperTradeRepository,
)

logger = logging.getLogger(__name__)


class SuspectQuote(Protocol):
    """What a quote, live or polled, is judged by."""

    @property
    def symbol(self) -> str: ...

    @property
    def last_price(self) -> float: ...

    @property
    def previous_close(self) -> float | None: ...


async def held_symbols(session: AsyncSession) -> set[str]:
    """Every stock an account holds, a trade waits on or a hold is open for."""
    trades = PaperTradeRepository(session)
    held = {trade.symbol for trade in await trades.waiting_trades()}
    for record in (await trades.records_by_player()).values():
        held |= rebuild_account(record).holdings.keys()
    return held | (await PaperSplitRepository(session).holds()).keys()


async def hold_suspects(
    session_factory: async_sessionmaker[AsyncSession],
    calendar: TradingCalendar,
    quotes: Iterable[SuspectQuote],
    now: datetime,
) -> None:
    """Put on hold each stock whose quote, taken in today's session, looks like a split.

    Only the close of the session before is compared with: with an older one a different
    previous close would be no sign of anything, and a stock without it is left alone.
    """
    quoted = {quote.symbol: quote for quote in quotes}
    day = eastern_day(now)
    price_day = previous_session(calendar, day)
    async with session_factory() as session:
        closes = await DailyBarRepository(session).closes_on(quoted.keys(), price_day)
        suspects = []
        for symbol, close in closes.items():
            quote = quoted[symbol]
            signs = split_signs(quote.last_price, quote.previous_close, close)
            if signs:
                suspects.append((quote, close, signs))
        if not suspects:
            return
        # So no fill is being made as the stock goes on hold.
        await PaperTradeRepository(session).lock_accounts()
        repository = PaperSplitRepository(session)
        raised = []
        for quote, close, found in suspects:
            raised_by = ", ".join(sorted(found))
            previous = None if quote.previous_close is None else Decimal(str(quote.previous_close))
            hold = SplitHold(symbol=quote.symbol, day=day, price=Decimal(str(close)), price_day=price_day)
            if await repository.hold(
                hold, held_at=now, quoted=Decimal(str(quote.last_price)), previous_close=previous, signs=raised_by
            ):
                raised.append((quote.symbol, raised_by, quote.last_price, quote.previous_close, close))
        await session.commit()
    for symbol, raised_by, price, previous_close, close in raised:
        logger.warning(
            "%s is on hold, it may have split (%s): quoted %s with a previous close of %s, %.4f stored for %s",
            symbol, raised_by, price, previous_close, close, price_day,
        )


def _ratio(stored: float, fresh: float) -> SplitRatio | None:
    """The split that rescaled a `stored` close to the `fresh` one; None for any other change."""
    return split_ratio(stored / fresh, CLOSE_TOLERANCE)


async def found_split(
    session: AsyncSession,
    calendar: TradingCalendar,
    symbol: str,
    stale: Sequence[tuple[StoredDailyBar, float]],
    fresh: Mapping[date, float],
) -> PaperSplit | None:
    """The split that explains why the `stale` stored bars, each with the fresh close of its
    session, no longer match; None for a change that is not one, such as a spin-off. `fresh`
    is the whole fresh history's closes.

    It took effect in the session after the last stale bar, or later where the stored bars had
    lagged behind: a session whose readings were still at the old price came before it.
    """
    bar, close = max(stale, key=lambda pair: pair[0].session_date)
    ratio = _ratio(bar.close, close)
    if ratio is None:
        return None
    day = _next_session(calendar, bar.session_date)
    factor = ratio.new_shares / ratio.old_shares
    readings = await IntradayRepository(session).last_prices_by_day(symbol, eastern_day_start(day))
    for session_date, price in sorted(readings.items()):
        adjusted = fresh.get(session_date)
        # Nearer the price before the split, `factor` times the adjusted one, than the adjusted one.
        if adjusted is not None and abs(math.log(price / (adjusted * factor))) < abs(math.log(price / adjusted)):
            day = _next_session(calendar, session_date)
    before = [session_date for session_date in fresh if session_date < day]
    # What a new share was worth before: the fresh history is already in new shares.
    return PaperSplit(
        symbol=symbol,
        day=day,
        new_shares=ratio.new_shares,
        old_shares=ratio.old_shares,
        price=Decimal(str(fresh[max(before)] if before else close)),
    )


def _next_session(calendar: TradingCalendar, day: date) -> date:
    return calendar.sessions_in_range(day + timedelta(days=1), day + SESSION_SEARCH)[0]


async def settle_split(
    session: AsyncSession,
    calendar: TradingCalendar,
    symbol: str,
    split: PaperSplit | None,
    through: date | None,
    now: datetime,
) -> None:
    """Settle what the fresh history of `symbol`, which runs `through` that session, says of it,
    in the caller's transaction, so that it commits with the bars it was worked out from.

    A `split` corrects the accounts and waiting trades that held the stock before it, once
    however often it is found. A hold ends when there is a split, or when the history reaches
    the session that raised it and shows none; the trades it held then wait for the next open.
    """
    trades = PaperTradeRepository(session)
    splits = PaperSplitRepository(session)
    await trades.lock_accounts()
    hold = (await splits.holds()).get(symbol)
    if split is None and (hold is None or through is None or through < hold.day):
        return
    if split is not None:
        records = await trades.records_by_player()
        if await splits.record(split, now):
            await _correct_holdings(session, split, records, now)
            await _correct_waiting(session, split, now)
            logger.info(
                "%s split %d-for-%d from %s: the accounts that held it are corrected",
                split.symbol, split.new_shares, split.old_shares, split.day,
            )
    if hold is not None:
        await splits.release(symbol, now)
        await trades.defer_waiting(symbol, now, _next_open(calendar, now))
        logger.info("%s is no longer on hold", symbol)


async def _correct_holdings(
    session: AsyncSession, split: PaperSplit, records: Mapping[int, list[AccountEvent]], now: datetime
) -> None:
    """Tell each player whose shares `split` changes; the split itself corrects their account,
    which is worked out from it. `records` are the accounts without it."""
    notices = PaperNoticeRepository(session)
    for player_id, record in records.items():
        before = rebuild_account(event for event in record if happened_at(event) < split.at)
        held = before.shares_of(split.symbol)
        if not held:
            continue
        shares_after, cash = split.convert(held)
        facts = NoticeFacts(
            shares=held,
            shares_after=shares_after,
            new_shares=split.new_shares,
            old_shares=split.old_shares,
            cash=cash or None,
        )
        await notices.add(player_id, NoticeKind.SPLIT, split.symbol, now, facts)


async def _correct_waiting(session: AsyncSession, split: PaperSplit, now: datetime) -> None:
    """Correct the shares of the trades that were waiting on the stock before it split, rounding
    down, and cancel one left with none."""
    trades = PaperTradeRepository(session)
    notices = PaperNoticeRepository(session)
    for trade in await trades.waiting_trades():
        # One placed from the split's session on already counts the new shares.
        if trade.symbol != split.symbol or trade.requested_at >= split.at:
            continue
        assert trade.shares is not None  # set as it began to wait
        shares_after = split.convert(trade.shares)[0]
        if shares_after:
            kind, changed = NoticeKind.WAITING_SPLIT, await trades.resize_waiting(trade.id, shares_after)
        else:
            kind, changed = NoticeKind.WAITING_SPLIT_CANCELLED, await trades.cancel_waiting(trade.id, now)
        if not changed:  # the player cancelled it
            continue
        facts = NoticeFacts(
            side=trade.side,
            shares=trade.shares,
            shares_after=shares_after,
            new_shares=split.new_shares,
            old_shares=split.old_shares,
        )
        await notices.add(trade.player_id, kind, trade.symbol, now, facts)


def _next_open(calendar: TradingCalendar, now: datetime) -> datetime:
    today = eastern_day(now)
    for day in calendar.sessions_in_range(today, today + SESSION_SEARCH):
        if (opens_at := calendar.session_open(day)) > now:
            return opens_at
    raise RuntimeError(f"no session opens in the {SESSION_SEARCH.days} days after {today}")


async def ping_unsettled_holds(
    session_factory: async_sessionmaker[AsyncSession], calendar: TradingCalendar, now: datetime
) -> None:
    """Send one Ops ping for each stock still on hold after two evenings: that of the session
    that raised the hold, and the next."""
    async with session_factory() as session:
        held = await PaperSplitRepository(session).mark_pinged(last_settled_session(calendar, now), now)
        await session.commit()
    for symbol, day in held:
        who = "SPY, which vs SPY is measured against," if symbol == BENCHMARK else symbol
        await notify_ops(
            f"Paper trading: {who} has been on hold since {day.isoformat()} and two evenings have not "
            "settled it. See the paper trading channel section of docs/operations.md."
        )
