"""Settles paper trades: the only place an account changes.

The bot stores a request and wakes this handler. While the market is open it fills the request
at the stock's last trade from one live quote, or refuses it with the reason. While it is
closed the request waits, if the account covers it, and cash or shares are set aside for it. A
request not settled within a minute is cancelled, so a trade never fills by surprise.

From the open the handler asks for quotes of the waiting trades once a minute, and fills each at
the first whose last trade is from that session's regular hours, in the order they were placed.
One that has no price by the close, whose stock the latest Universe no longer lists, or that the
account no longer covers, is cancelled. The player is told either way.

A stock that has left the listings cannot be traded, so the nightly Universe job closes every
holding of it at its last stored price, pays its players the cash and cancels the trades
waiting on it.

A stock that may have split is on hold: nothing trades it, and the trades waiting on it neither
fill nor run out. The evening's bars pass settles the hold.

Accounts are changed one at a time under a database lock, so two changes cannot spend the same
cash. A fill never uses a stored price.
"""

import logging
from collections.abc import Callable, Mapping
from datetime import datetime
from decimal import Decimal
from itertools import batched
from typing import Protocol

from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from rs_analysis.paper import (
    HeldPrice,
    PriceSource,
    cash_set_aside,
    good_price,
    latest_fills,
    market_price,
    rebuild_account,
    shares_set_aside,
)
from rs_domain import (
    BENCHMARK,
    MAX_TRADE_AGE,
    SNAPSHOTS_MISSING_TO_CLOSE,
    AccountEvent,
    Clock,
    ClosedPosition,
    NoticeFacts,
    NoticeKind,
    PaperFill,
    PaperTradeRequest,
    RefusalFacts,
    TradeRefusal,
    TradeSide,
    TradeState,
    TradingCalendar,
    eastern_day,
)
from rs_ingest.intraday_poll import QUOTE_BATCH_SIZE
from rs_ingest.monitored import BatchQuoteSource
from rs_ingest.rate_limit import RateLimiter
from rs_ingest.sessions import next_open
from rs_ingest.splits import hold_suspects
from rs_ingest.wake_loop import run_on_notify
from rs_persistence import (
    TRADE_NOTIFY_CHANNEL,
    TRADE_REQUEST_WINDOW,
    PaperNoticeRepository,
    PaperSplitRepository,
    PaperTradeRepository,
    UniverseRepository,
)
from rs_query import latest_prices
from rs_sources.schwab import TOKEN_ERRORS, BatchQuote

logger = logging.getLogger(__name__)


class SchwabGate(Protocol):
    """The slice of the daemon's TokenGate a trade needs."""

    @property
    def dead(self) -> bool: ...

    async def trip(self, reason: str, *, run_started: datetime | None = None) -> None: ...


class _Refused(Exception):
    def __init__(self, refusal: TradeRefusal, **facts: object) -> None:
        super().__init__(refusal.value)
        self.refusal = refusal
        self.facts = RefusalFacts.model_validate(facts)


async def tell_of_waiting_trade(
    session: AsyncSession,
    trade: PaperTradeRequest,
    kind: NoticeKind,
    now: datetime,
    *,
    price: Decimal | None = None,
    traded_at: datetime | None = None,
    short_by: Decimal | None = None,
) -> None:
    """Store what happened to a waiting trade, for its player to be told."""
    facts = NoticeFacts(
        side=trade.side, shares=trade.shares, price=price, traded_at=traded_at, short_by=short_by
    )
    await PaperNoticeRepository(session).add(trade.player_id, kind, trade.symbol, now, facts)


async def cancel_waiting_trade(
    session: AsyncSession,
    trade: PaperTradeRequest,
    kind: NoticeKind,
    now: datetime,
    *,
    price: Decimal | None = None,
    traded_at: datetime | None = None,
    short_by: Decimal | None = None,
) -> None:
    """Cancel a waiting trade the player did not cancel, and tell them why. The caller holds
    the trade's lock and commits."""
    await PaperTradeRepository(session).cancel_waiting(trade.id, now)
    await tell_of_waiting_trade(session, trade, kind, now, price=price, traded_at=traded_at, short_by=short_by)


async def close_vanished_positions(session_factory: async_sessionmaker[AsyncSession], clock: Clock) -> None:
    """See to the stocks that the latest `SNAPSHOTS_MISSING_TO_CLOSE` stored Universe snapshots
    do not list: every holding of one is closed, all at one price, the trades waiting on it are
    cancelled, and their players are told. One on hold is closed at its last good price, the
    one its shares are still counted at, and its hold ends."""
    async with session_factory() as session:
        repo = PaperTradeRepository(session)
        await repo.lock_accounts()
        records = await repo.records_by_player()
        accounts = {player_id: rebuild_account(record) for player_id, record in records.items()}
        waiting = await repo.waiting_trades()
        wanted = {symbol for account in accounts.values() for symbol in account.holdings}
        wanted |= {trade.symbol for trade in waiting}
        splits = PaperSplitRepository(session)
        holds = await splits.holds()
        wanted |= holds.keys()
        gone = await UniverseRepository(session).missing_from_latest(wanted, SNAPSHOTS_MISSING_TO_CLOSE)
        if not gone:
            return
        prices = await _closing_prices(session, gone, records)
        now = clock.now()
        for symbol in gone & holds.keys():
            prices[symbol] = good_price(holds[symbol])
            await splits.release(symbol, now)
        cancelled: list[PaperTradeRequest] = []
        for trade in waiting:
            # The player may have cancelled it since it was read.
            if trade.symbol in gone and await repo.lock_open(trade.id, TradeState.WAITING):
                await repo.cancel_waiting(trade.id, now)
                cancelled.append(trade)
        notices = PaperNoticeRepository(session)
        closed: list[ClosedPosition] = []
        told: set[tuple[int, str]] = set()
        for player_id, account in accounts.items():
            for symbol in sorted(gone & account.holdings.keys()):
                price = prices[symbol]
                position = ClosedPosition(
                    player_id=player_id,
                    symbol=symbol,
                    shares=account.holdings[symbol].shares,
                    price=price.amount,
                    price_day=price.day,
                    price_at=price.at,
                    closed_at=now,
                )
                await repo.close_position(position)
                facts = NoticeFacts(
                    shares=position.shares,
                    price=price.amount,
                    price_day=price.day,
                    price_at=price.at,
                    waiting_cancelled=any(t.player_id == player_id and t.symbol == symbol for t in cancelled),
                )
                await notices.add(player_id, NoticeKind.POSITION_CLOSED, symbol, now, facts)
                closed.append(position)
                told.add((player_id, symbol))
        # A holder's one message says it; anyone else is told of each trade.
        for trade in cancelled:
            if (trade.player_id, trade.symbol) not in told:
                await tell_of_waiting_trade(session, trade, NoticeKind.WAITING_NOT_LISTED, now)
        await session.commit()
    for position in closed:
        logger.info("closed a position of %d %s: it left the listings", position.shares, position.symbol)
    for trade in cancelled:
        logger.info("waiting trade %d cancelled: %s left the listings", trade.id, trade.symbol)


async def _closing_prices(
    session: AsyncSession, symbols: set[str], records: Mapping[int, list[AccountEvent]]
) -> dict[str, HeldPrice]:
    """Each stock's last stored price; where no reading or daily close is stored, that of the
    latest fill of it by any player. A stock with neither is held by nobody."""
    stored = await latest_prices(session, symbols)
    fills = sorted(
        (fill for record in records.values() for fill in latest_fills(record).values()),
        key=lambda fill: fill.filled_at,
    )
    prices = {
        fill.symbol: HeldPrice(fill.price, PriceSource.FILL, eastern_day(fill.traded_at), fill.traded_at)
        for fill in fills
        if fill.symbol in symbols
    }
    for symbol in symbols:
        price = market_price(stored.readings.get(symbol), stored.closes.get(symbol))
        if price is not None:
            prices[symbol] = price
    return prices


class PaperTradeHandler:
    def __init__(
        self,
        session_factory: async_sessionmaker[AsyncSession],
        quotes: Callable[[], BatchQuoteSource],
        gate: SchwabGate,
        limiter: RateLimiter,
        calendar: TradingCalendar,
        clock: Clock,
        *,
        conninfo: str | None = None,
        poll_seconds: float = 5.0,
    ) -> None:
        self._session_factory = session_factory
        self._quotes = quotes
        self._gate = gate
        self._limiter = limiter
        self._calendar = calendar
        self._clock = clock
        self._conninfo = conninfo
        self._poll_seconds = poll_seconds
        # The clock minute the waiting trades were last quoted in.
        self._quoted_minute: datetime | None = None

    async def run(self) -> None:
        """Handle requests until cancelled."""
        await run_on_notify(
            self.process_once,
            name="paper trade",
            channel=TRADE_NOTIFY_CHANNEL,
            conninfo=self._conninfo,
            poll_seconds=self._poll_seconds,
        )

    async def process_once(self) -> None:
        """Settle every open request, oldest first, then see to the waiting trades; one that
        fails does not hold up the rest."""
        async with self._session_factory() as session:
            requests = await PaperTradeRepository(session).open_requests()
        for request in requests:
            try:
                await self._settle(request)
            except Exception:
                logger.exception("paper trade request %d could not be settled", request.id)
        await self._see_to_waiting()

    async def _settle(self, request: PaperTradeRequest) -> None:
        refused: _Refused | None = None
        quotes: dict[str, BatchQuote] = {}
        # A request already too old is cancelled below, and one for a closed market will wait:
        # neither asks Schwab.
        if not self._expired(request):
            try:
                await self._check_stock(request)
                if self._session(self._clock.now())[1]:
                    quotes = await self._live_quotes(request)
            except _Refused as exc:
                refused = exc
        async with self._session_factory() as session:
            repo = PaperTradeRepository(session)
            if not await repo.lock_open(request.id):
                return
            # Read under the lock: the wait for a quote or the lock may have used up the minute.
            now = self._clock.now()
            if self._expired(request):
                await repo.cancel(request.id, now)
                outcome = "cancelled, not settled in time"
            else:
                if refused is None and await self._on_hold(session, request.symbol):
                    refused = _Refused(TradeRefusal.ON_HOLD)
                if refused is None:
                    opens_at, is_open = self._session(now)
                    # The market opened since it was looked at: the next pass has a quote for it.
                    if is_open and not quotes:
                        return
                    try:
                        if is_open:
                            await repo.fill(await self._fill(repo, request, quotes, opens_at, now))
                            outcome = "filled"
                        else:
                            await self._let_wait(session, repo, request, opens_at)
                            outcome = "waiting for the open"
                    except _Refused as exc:
                        refused = exc
                if refused is not None:
                    await repo.refuse(request.id, refused.refusal, refused.facts, now)
                    outcome = f"refused, {refused.refusal}"
            await session.commit()
        logger.info("paper trade request %d %s", request.id, outcome)

    def _expired(self, request: PaperTradeRequest) -> bool:
        return self._clock.now() - request.requested_at >= TRADE_REQUEST_WINDOW

    def _session(self, now: datetime) -> tuple[datetime, bool]:
        """The open of the session `now` is in, and True; outside one, the next open, and False."""
        today = eastern_day(now)
        if self._calendar.is_session(today):
            opens_at = self._calendar.session_open(today)
            if opens_at <= now < self._calendar.session_close(today):
                return opens_at, True
        return next_open(self._calendar, now), False

    async def _check_stock(self, request: PaperTradeRequest) -> None:
        if not await self._listed(request.symbol):
            raise _Refused(TradeRefusal.UNKNOWN_STOCK)
        async with self._session_factory() as session:
            if await self._on_hold(session, request.symbol):
                raise _Refused(TradeRefusal.ON_HOLD)

    async def _on_hold(self, session: AsyncSession, symbol: str) -> bool:
        return symbol in await PaperSplitRepository(session).holds()

    async def _listed(self, symbol: str) -> bool:
        """Whether the latest Universe lists `symbol`; a stock it does not list cannot be traded."""
        async with self._session_factory() as session:
            universe = UniverseRepository(session)
            header = await universe.latest_header()
            return header is not None and await universe.lists(symbol, header.snapshot_date)

    async def _live_quotes(self, request: PaperTradeRequest) -> dict[str, BatchQuote]:
        """The stock's quote, with SPY's from the same call for an account this may open."""
        if self._gate.dead:
            raise _Refused(TradeRefusal.SCHWAB_SIGNED_OUT)
        symbols = list(dict.fromkeys([request.symbol, BENCHMARK]))
        started = self._clock.now()
        await self._limiter.acquire()
        try:
            answer = await self._quotes().quotes(symbols)
        except TOKEN_ERRORS as exc:
            await self._gate.trip(f"paper trade: {exc}", run_started=started)
            raise _Refused(TradeRefusal.SCHWAB_SIGNED_OUT) from exc
        except Exception as exc:
            logger.warning("paper trade request %d: no quote (%s)", request.id, type(exc).__name__)
            raise _Refused(TradeRefusal.SCHWAB_FAILING) from exc
        found = {quote.symbol: quote for quote in answer.quotes}
        await hold_suspects(self._session_factory, self._calendar, found.values(), self._clock.now())
        if request.symbol not in found:
            unusable = request.symbol in answer.unusable
            raise _Refused(TradeRefusal.SCHWAB_FAILING if unusable else TradeRefusal.NO_QUOTE)
        return found

    async def _fill(
        self,
        repo: PaperTradeRepository,
        request: PaperTradeRequest,
        quotes: dict[str, BatchQuote],
        opens_at: datetime,
        now: datetime,
    ) -> PaperFill:
        """The fill `request` makes at its quote, in the session that opened at `opens_at`;
        refuses what the price or the account does not allow."""
        quote = quotes[request.symbol]
        traded_at = quote.trade_time
        if traded_at is None or now - traded_at > MAX_TRADE_AGE:
            raise _Refused(TradeRefusal.STALE_PRICE, traded_at=traded_at)
        if traded_at < opens_at:
            raise _Refused(TradeRefusal.NOT_TRADED_TODAY)
        price = _exact(quote.last_price)
        record = await repo.record(request.player_id)
        quoted = HeldPrice(price, PriceSource.READING, eastern_day(traded_at), traded_at)
        shares = await self._check_account(repo, request, record, quoted)
        spy_price = None
        if not record:
            # vs SPY is measured from here and cannot be filled in later, so no SPY, no account.
            spy = quotes.get(BENCHMARK)
            if spy is None:
                raise _Refused(TradeRefusal.SCHWAB_FAILING)
            spy_price = _exact(spy.last_price)
        return PaperFill(
            request_id=request.id,
            player_id=request.player_id,
            symbol=request.symbol,
            side=request.side,
            shares=shares,
            price=price,
            traded_at=traded_at,
            filled_at=now,
            spy_price=spy_price,
        )

    async def _check_account(
        self,
        repo: PaperTradeRepository,
        request: PaperTradeRequest,
        record: list[AccountEvent],
        price: HeldPrice | None,
    ) -> int:
        """The shares `request` trades, out of what no waiting trade has set aside; refuses what
        that does not cover. A buy needs a `price`."""
        account = rebuild_account(record)
        waiting = await repo.waiting_trades(request.player_id)
        if request.side is TradeSide.SELL:
            held = account.shares_of(request.symbol)
            aside = shares_set_aside(waiting, request.symbol)
            shares = held - aside if request.shares is None else request.shares
            if not 0 < shares <= held - aside:
                raise _Refused(TradeRefusal.NOT_ENOUGH_SHARES, shares_held=held, shares_set_aside=aside or None)
            return shares
        assert request.shares is not None  # only a sell can ask for everything
        if price is None:
            raise _Refused(TradeRefusal.NO_STORED_PRICE)
        cash_aside = cash_set_aside(waiting)
        cost = price.amount * request.shares
        if cost > account.cash - cash_aside:
            raise _Refused(
                TradeRefusal.NOT_ENOUGH_CASH,
                cost=cost,
                cash=account.cash - cash_aside,
                set_aside=cash_aside or None,
                traded_at=price.at,
                price_day=price.day,
            )
        return request.shares

    async def _let_wait(
        self,
        session: AsyncSession,
        repo: PaperTradeRepository,
        request: PaperTradeRequest,
        opens_at: datetime,
    ) -> None:
        """Accept `request` as waiting for the open at `opens_at`: a buy at the last stored
        price, whose cost is set aside."""
        price = None
        if request.side is TradeSide.BUY:
            prices = await latest_prices(session, [request.symbol])
            price = market_price(prices.readings.get(request.symbol), prices.closes.get(request.symbol))
        shares = await self._check_account(repo, request, await repo.record(request.player_id), price)
        await repo.accept_waiting(
            request.id,
            opens_at,
            shares,
            None if price is None else price.amount * shares,
            price_day=None if price is None else price.day,
            price_at=None if price is None else price.at,
        )

    # --- waiting trades ------------------------------------------------------

    async def _see_to_waiting(self) -> None:
        """Cancel the waiting trades whose session has closed, and once a minute try to fill
        those whose session is open; one whose stock is on hold is left as it is."""
        async with self._session_factory() as session:
            waiting = await PaperTradeRepository(session).waiting_trades()
            holds = await PaperSplitRepository(session).holds()
        waiting = [trade for trade in waiting if trade.symbol not in holds]
        now = self._clock.now()
        due = []
        for trade in waiting:
            assert trade.opens_at is not None  # set as it began to wait
            try:
                if now >= self._closes_at(trade.opens_at):
                    await self._cancel_unfillable(trade, NoticeKind.WAITING_NO_PRICE)
                elif now >= trade.opens_at:
                    if await self._listed(trade.symbol):
                        due.append(trade)
                    else:
                        await self._cancel_unfillable(trade, NoticeKind.WAITING_NOT_LISTED)
            except Exception:
                logger.exception("waiting trade %d could not be seen to", trade.id)
        minute = now.replace(second=0, microsecond=0)
        if not due or minute == self._quoted_minute or self._gate.dead:
            return
        self._quoted_minute = minute
        quotes = await self._waiting_quotes(due)
        for trade in due:
            try:
                await self._fill_waiting(trade, quotes)
            except Exception:
                logger.exception("waiting trade %d could not be settled", trade.id)

    def _closes_at(self, opens_at: datetime) -> datetime:
        return self._calendar.session_close(eastern_day(opens_at))

    async def _waiting_quotes(self, due: list[PaperTradeRequest]) -> dict[str, BatchQuote]:
        """Quotes of the waiting stocks, with SPY's for an account a fill may open, in as few
        calls as they fit; a stock whose call fails is asked for again next minute."""
        symbols = dict.fromkeys([BENCHMARK, *(trade.symbol for trade in due)])
        found: dict[str, BatchQuote] = {}
        for batch in batched(symbols, QUOTE_BATCH_SIZE, strict=False):
            started = self._clock.now()
            await self._limiter.acquire()
            try:
                answer = await self._quotes().quotes(batch)
            except TOKEN_ERRORS as exc:
                await self._gate.trip(f"waiting trades: {exc}", run_started=started)
                break
            except Exception as exc:
                logger.warning("waiting trades: no quotes (%s)", type(exc).__name__)
                continue
            found |= {quote.symbol: quote for quote in answer.quotes}
        await hold_suspects(self._session_factory, self._calendar, found.values(), self._clock.now())
        return found

    async def _fill_waiting(self, trade: PaperTradeRequest, quotes: dict[str, BatchQuote]) -> None:
        """Fill `trade` if its quote's last trade is from the session it waits for, or cancel it
        if the account no longer covers it at that price; else it goes on waiting."""
        assert trade.opens_at is not None and trade.shares is not None
        quote = quotes.get(trade.symbol)
        if quote is None or quote.trade_time is None:
            return
        traded_at = quote.trade_time
        if not trade.opens_at <= traded_at <= self._closes_at(trade.opens_at):
            return
        price = _exact(quote.last_price)
        async with self._session_factory() as session:
            repo = PaperTradeRepository(session)
            if not await repo.lock_open(trade.id, TradeState.WAITING):
                return  # the player cancelled it
            if await self._on_hold(session, trade.symbol):
                return
            now = self._clock.now()
            record = await repo.record(trade.player_id)
            account = rebuild_account(record)
            kind = NoticeKind.WAITING_FILLED
            short_by = None
            if trade.side is TradeSide.SELL:
                if trade.shares > account.shares_of(trade.symbol):
                    kind = NoticeKind.WAITING_NOT_ENOUGH_SHARES
            else:
                # Its own set-aside cash and the free cash: all but what other buys have set aside.
                others = [t for t in await repo.waiting_trades(trade.player_id) if t.id != trade.id]
                shortfall = price * trade.shares - (account.cash - cash_set_aside(others))
                if shortfall > 0:
                    kind, short_by = NoticeKind.WAITING_NOT_ENOUGH_CASH, shortfall
            if kind is NoticeKind.WAITING_FILLED:
                spy_price = None
                if not record:
                    spy = quotes.get(BENCHMARK)
                    if spy is None:
                        return
                    spy_price = _exact(spy.last_price)
                await repo.fill(
                    PaperFill(
                        request_id=trade.id,
                        player_id=trade.player_id,
                        symbol=trade.symbol,
                        side=trade.side,
                        shares=trade.shares,
                        price=price,
                        traded_at=traded_at,
                        filled_at=now,
                        spy_price=spy_price,
                    )
                )
                await tell_of_waiting_trade(session, trade, kind, now, price=price, traded_at=traded_at)
            else:
                await cancel_waiting_trade(
                    session, trade, kind, now, price=price, traded_at=traded_at, short_by=short_by
                )
            await session.commit()
        logger.info("waiting trade %d: %s", trade.id, kind.value)

    async def _cancel_unfillable(self, trade: PaperTradeRequest, kind: NoticeKind) -> None:
        now = self._clock.now()
        async with self._session_factory() as session:
            repo = PaperTradeRepository(session)
            if not await repo.lock_open(trade.id, TradeState.WAITING):
                return
            current = await repo.get(trade.id)
            assert current is not None  # it was just locked
            # Since it was read, its stock may have gone on hold, or a hold have moved it on.
            if current.opens_at != trade.opens_at or await self._on_hold(session, trade.symbol):
                return
            await cancel_waiting_trade(session, trade, kind, now)
            await session.commit()
        logger.info("waiting trade %d: %s", trade.id, kind.value)


def _exact(price: float) -> Decimal:
    """Schwab's price with the digits it was sent with."""
    return Decimal(str(price))
