"""splits: how a stock that may have split is noticed, and how one that did is told apart.

Every quote for a fill, and every intraday reading of a held stock, is judged against the close
stored for the session before; a stock it looks to have split is put on hold. The evening's
bars pass settles each hold, from the stored history against a fresh one, and a split it finds
corrects the accounts that held the stock and the trades that were waiting on it.
"""

import logging
import math
from collections.abc import Iterable, Mapping
from datetime import date, datetime, time
from decimal import Decimal
from typing import Protocol

from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from rs_analysis.paper import paid_before_split, rebuild_account
from rs_analysis.splits import CLOSE_TOLERANCE, split_ratio, split_signs
from rs_domain import (
    BENCHMARK,
    AccountEvent,
    Clock,
    NoticeFacts,
    NoticeKind,
    PaperSplit,
    SplitHold,
    SplitTrade,
    StoredDailyBar,
    TradingCalendar,
    eastern_day,
    eastern_day_start,
    happened_at,
    previous_session,
)
from rs_ingest.sessions import (
    bars_stop_time,
    evening_start,
    last_evening_session,
    next_open,
    next_session,
)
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


async def found_split(
    session: AsyncSession,
    calendar: TradingCalendar,
    symbol: str,
    bar: StoredDailyBar,
    close: float,
    fresh: Mapping[date, float],
) -> PaperSplit | None:
    """The split that explains why `bar`, the newest stored one that no longer matches, now
    closes at `close`; None for a change that is not one, such as a spin-off. `fresh` is the
    whole fresh history's closes.

    It took effect in the session after that bar, or later where the stored bars had lagged
    behind: a session whose readings were still at the old price came before it.
    """
    ratio = split_ratio(bar.close / close, CLOSE_TOLERANCE)
    if ratio is None:
        return None
    day = next_session(calendar, bar.session_date)
    factor = ratio.new_shares / ratio.old_shares
    readings = await IntradayRepository(session).last_prices_by_day(symbol, eastern_day_start(day))
    for session_date, price in sorted(readings.items()):
        adjusted = fresh.get(session_date)
        # Nearer the price before the split, `factor` times the adjusted one, than the adjusted one.
        if adjusted is not None and abs(math.log(price / (adjusted * factor))) < abs(math.log(price / adjusted)):
            day = next_session(calendar, session_date)
    before = [session_date for session_date in fresh if session_date < day]
    # What a new share was worth before: the fresh history is already in new shares.
    return PaperSplit(
        symbol=symbol,
        day=day,
        new_shares=ratio.new_shares,
        old_shares=ratio.old_shares,
        price=Decimal(str(fresh[max(before)] if before else close)),
    )


async def settle_split(
    session: AsyncSession,
    calendar: TradingCalendar,
    symbol: str,
    split: PaperSplit | None,
    through: date | None,
    clock: Clock,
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
    # Read under the lock: a position closed while this waited for it was closed before the split
    # is recorded, and its time has to say so.
    now = clock.now()
    hold = (await splits.holds()).get(symbol)
    if split is None and (hold is None or through is None or through < hold.day):
        return
    if split is not None:
        records = await trades.records_by_player()
        if await splits.record(split, now):
            split = split.model_copy(update={"recorded_at": now})
            await _correct(session, calendar, split, records, now)
            logger.info(
                "%s split %d-for-%d from %s: the accounts that held it are corrected",
                split.symbol, split.new_shares, split.old_shares, split.day,
            )
    if hold is not None:
        await splits.release(symbol, now)
        await trades.defer_waiting(symbol, now, next_open(calendar, now))
        logger.info("%s is no longer on hold", symbol)


async def _correct(
    session: AsyncSession,
    calendar: TradingCalendar,
    split: PaperSplit,
    records: Mapping[int, list[AccountEvent]],
    now: datetime,
) -> None:
    """Correct the waiting trades for `split`, and tell each player it changes anything for, in
    one message. The split itself corrects their account, which is worked out from it;
    `records` are the accounts without it."""
    waiting = await _correct_waiting(session, split, calendar.session_open(split.day), now)
    # A position closed before the split was known was paid for as it stood: nothing changes.
    held = {
        player_id: rebuild_account(e for e in record if happened_at(e) < split.at).shares_of(split.symbol)
        for player_id, record in records.items()
        if not paid_before_split(record, split)
    }
    players = {player_id for player_id, shares in held.items() if shares} | waiting.keys()
    notices = PaperNoticeRepository(session)
    for player_id in sorted(players):
        shares = held.get(player_id) or None
        shares_after, cash = (None, None) if shares is None else split.convert(shares)
        facts = NoticeFacts(
            shares=shares,
            shares_after=shares_after,
            new_shares=split.new_shares,
            old_shares=split.old_shares,
            cash=cash or None,
            waiting=tuple(waiting.get(player_id, ())),
        )
        await notices.add(player_id, NoticeKind.SPLIT, split.symbol, now, facts)


async def _correct_waiting(
    session: AsyncSession, split: PaperSplit, first_traded: datetime, now: datetime
) -> dict[int, list[SplitTrade]]:
    """Correct the shares of the trades placed before the stock `first_traded` at the new shares
    and still waiting, rounding down, with a buy's set-aside cash, and cancel one left with none; what changed, by player."""
    trades = PaperTradeRepository(session)
    changed: dict[int, list[SplitTrade]] = {}
    for trade in await trades.waiting_trades():
        # Until that open, positions and prices still showed the old shares.
        if trade.symbol != split.symbol or trade.requested_at >= first_traded:
            continue
        assert trade.shares is not None  # set as it began to wait
        shares_after = split.convert(trade.shares)[0]
        if shares_after:
            # The cash for the part share that was rounded off is set aside no longer.
            set_aside = trade.set_aside
            if set_aside is not None:
                set_aside = set_aside * (shares_after * split.old_shares) / (trade.shares * split.new_shares)
            still_waited = await trades.resize_waiting(trade.id, shares_after, set_aside)
        else:
            still_waited = await trades.cancel_waiting(trade.id, now)
        if still_waited:  # else the player cancelled it
            change = SplitTrade(side=trade.side, shares=trade.shares, shares_after=shares_after)
            changed.setdefault(trade.player_id, []).append(change)
    return changed


async def ping_unsettled_holds(
    session_factory: async_sessionmaker[AsyncSession],
    calendar: TradingCalendar,
    now: datetime,
    bars_stop_at: time,
) -> None:
    """Send one Ops ping for each stock still on hold after two evenings: that of the session
    that raised the hold, and the next. An evening is over when its bars pass has to stop, at
    `bars_stop_at` Central, whether or not the pass ran."""
    over = last_evening_session(calendar, now)
    if now < bars_stop_time(evening_start(over), bars_stop_at):
        over = previous_session(calendar, over)
    async with session_factory() as session:
        held = await PaperSplitRepository(session).mark_pinged(over, now)
        await session.commit()
    for symbol, day in held:
        who = "SPY, which vs SPY is measured against," if symbol == BENCHMARK else symbol
        await notify_ops(
            f"Paper trading: {who} has been on hold since {day.isoformat()} and two evenings have not "
            "settled it. See the Splits and holds section of docs/operations.md."
        )
