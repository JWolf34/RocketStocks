"""Settles paper trades: the only place an account changes.

The bot stores a request and wakes this handler, which fills it at the stock's last trade from
one live quote, or refuses it with the reason. A request not settled within a minute is
cancelled, so a trade never fills by surprise. Requests are settled one at a time under a
database lock, so two cannot spend the same cash, and a stored price is never used.
"""

import logging
from collections.abc import Callable
from datetime import datetime
from decimal import Decimal
from typing import Protocol

from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from rs_analysis.paper import rebuild_account
from rs_domain import (
    BENCHMARK,
    MAX_TRADE_AGE,
    Clock,
    PaperFill,
    PaperTradeRequest,
    RefusalFacts,
    TradeRefusal,
    TradeSide,
    TradingCalendar,
    eastern_day,
)
from rs_ingest.monitored import BatchQuoteSource
from rs_ingest.rate_limit import RateLimiter
from rs_ingest.sessions import SESSION_SEARCH
from rs_ingest.wake_loop import run_on_notify
from rs_persistence import (
    TRADE_NOTIFY_CHANNEL,
    TRADE_REQUEST_WINDOW,
    PaperTradeRepository,
    UniverseRepository,
)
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
        """Settle every open request, oldest first; one that fails does not hold up the rest."""
        async with self._session_factory() as session:
            requests = await PaperTradeRepository(session).open_requests()
        for request in requests:
            try:
                await self._settle(request)
            except Exception:
                logger.exception("paper trade request %d could not be settled", request.id)

    async def _settle(self, request: PaperTradeRequest) -> None:
        refused: _Refused | None = None
        quotes: dict[str, BatchQuote] = {}
        # A request already too old is cancelled below, without asking Schwab.
        if not self._expired(request):
            try:
                await self._check_market_and_stock(request)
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
                if refused is None:
                    try:
                        await repo.fill(await self._fill(repo, request, quotes, now))
                        outcome = "filled"
                    except _Refused as exc:
                        refused = exc
                if refused is not None:
                    await repo.refuse(request.id, refused.refusal, refused.facts, now)
                    outcome = f"refused, {refused.refusal}"
            await session.commit()
        logger.info("paper trade request %d %s", request.id, outcome)

    def _expired(self, request: PaperTradeRequest) -> bool:
        return self._clock.now() - request.requested_at >= TRADE_REQUEST_WINDOW

    def _check_market_open(self, now: datetime) -> datetime:
        """The open of the session `now` is in; refuses outside one, saying when the next is."""
        today = eastern_day(now)
        for day in self._calendar.sessions_in_range(today, today + SESSION_SEARCH):
            opens_at = self._calendar.session_open(day)
            if now < opens_at:
                raise _Refused(TradeRefusal.MARKET_CLOSED, opens_at=opens_at)
            if now < self._calendar.session_close(day):
                return opens_at
        raise RuntimeError(f"no session in the {SESSION_SEARCH.days} days after {today}")

    async def _check_market_and_stock(self, request: PaperTradeRequest) -> None:
        self._check_market_open(self._clock.now())
        async with self._session_factory() as session:
            universe = UniverseRepository(session)
            header = await universe.latest_header()
            if header is None or not await universe.lists(request.symbol, header.snapshot_date):
                raise _Refused(TradeRefusal.UNKNOWN_STOCK)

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
        if request.symbol not in found:
            unusable = request.symbol in answer.unusable
            raise _Refused(TradeRefusal.SCHWAB_FAILING if unusable else TradeRefusal.NO_QUOTE)
        return found

    async def _fill(
        self,
        repo: PaperTradeRepository,
        request: PaperTradeRequest,
        quotes: dict[str, BatchQuote],
        now: datetime,
    ) -> PaperFill:
        """The fill `request` makes at its quote; refuses what the price or the account does not allow."""
        opens_at = self._check_market_open(now)
        quote = quotes[request.symbol]
        traded_at = quote.trade_time
        if traded_at is None or now - traded_at > MAX_TRADE_AGE:
            raise _Refused(TradeRefusal.STALE_PRICE, traded_at=traded_at)
        if traded_at < opens_at:
            raise _Refused(TradeRefusal.NOT_TRADED_TODAY)
        price = _exact(quote.last_price)
        fills = await repo.fills(request.player_id)
        account = rebuild_account(fills)
        held = account.shares_of(request.symbol)
        shares = held if request.shares is None else request.shares
        if request.side is TradeSide.SELL:
            if not 0 < shares <= held:
                raise _Refused(TradeRefusal.NOT_ENOUGH_SHARES, shares_held=held)
        elif price * shares > account.cash:
            raise _Refused(TradeRefusal.NOT_ENOUGH_CASH, cost=price * shares, cash=account.cash)
        spy_price = None
        if not fills:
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


def _exact(price: float) -> Decimal:
    """Schwab's price with the digits it was sent with."""
    return Decimal(str(price))
