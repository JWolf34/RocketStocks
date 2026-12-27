"""One pass of the trade handler, from stored requests and faked quotes to the stored result.

The database is real, the clock fixed and the calendar the exchange's; Schwab is faked at
`get_quotes`, so the adapter that reads the answer is real too.
"""

import asyncio
from datetime import UTC, date, datetime, timedelta
from decimal import Decimal

import pytest
from sqlalchemy import select

from rs_analysis.paper import rebuild_account
from rs_domain import (
    EASTERN,
    ClosedPosition,
    IntradayPoll,
    IntradayReading,
    NoticeKind,
    PaperFill,
    ReadingOrigin,
    SplitHold,
    StoredDailyBar,
    TradeRefusal,
    TradeSide,
    TradeState,
    UniverseCounts,
    UniverseListing,
    UniverseSnapshot,
)
from rs_ingest.monitored import MonitoredBatchQuotes
from rs_ingest.paper_trades import PaperTradeHandler, close_vanished_positions
from rs_ingest.rate_limit import RateLimiter
from rs_observability import HealthTracker
from rs_persistence import (
    DailyBarRepository,
    IntradayRepository,
    PaperFillRow,
    PaperNoticeRepository,
    PaperSplitRepository,
    PaperTradeRepository,
    UniverseRepository,
    psycopg_conninfo,
)
from rs_sources import ExchangeCalendar
from rs_sources.schwab import SchwabAuthError, SchwabMarketData

CALENDAR = ExchangeCalendar()


def eastern(day: date, hour: int, minute: int, second: int = 0) -> datetime:
    return datetime(day.year, day.month, day.day, hour, minute, second, tzinfo=EASTERN).astimezone(UTC)


MONDAY = date(2026, 10, 19)
TEN = eastern(MONDAY, 10, 0)
HALF_DAY = date(2026, 11, 27)  # closes 13:00 ET
ALEX, SAM = 7, 8


class FakeClock:
    def __init__(self) -> None:
        self.current = TEN

    def now(self) -> datetime:
        return self.current


class FakeResponse:
    def __init__(self, payload, status_code=200) -> None:
        self.status_code = status_code
        self._payload = payload

    def json(self):
        return self._payload


class FakeSchwab:
    """schwab-py's get_quotes: `prices` are the stocks it knows, each last traded `age`
    before the clock's now unless `traded` says when."""

    def __init__(self, clock: FakeClock) -> None:
        self.clock = clock
        self.calls: list[list[str]] = []
        self.prices: dict[str, float] = {"AAA": 20.5, "BBB": 1000.0, "SPY": 600.25}
        self.age = timedelta(seconds=2)
        self.traded: dict[str, datetime | None] = {}
        self.unusable: set[str] = set()
        self.previous_close: dict[str, float] = {}  # none is given unless set
        self.failure: int | Exception | None = None
        self.during_call = None  # awaited while the answer is on its way

    async def get_quotes(self, symbols):
        self.calls.append(list(symbols))
        if self.during_call is not None:
            await self.during_call()
        if isinstance(self.failure, Exception):
            raise self.failure
        if self.failure is not None:
            return FakeResponse({}, status_code=self.failure)
        payload = {}
        for symbol in symbols:
            if symbol not in self.prices:
                payload.setdefault("errors", {"invalidSymbols": []})["invalidSymbols"].append(symbol)
                continue
            traded = self.traded.get(symbol, self.clock.now() - self.age)
            quote = {
                "lastPrice": 0 if symbol in self.unusable else self.prices[symbol],
                "closePrice": self.previous_close.get(symbol),
                "totalVolume": 1_000,
                "quoteTime": int(self.clock.now().timestamp() * 1000),
            }
            if traded is not None:
                quote["tradeTime"] = int(traded.timestamp() * 1000)
            payload[symbol] = {"quote": quote}
        return FakeResponse(payload)


class Gate:
    def __init__(self) -> None:
        self.dead = False
        self.trips: list[str] = []

    async def trip(self, reason: str, *, run_started: datetime | None = None) -> None:
        self.dead = True
        self.trips.append(reason)


class Desk:
    """The handler over a fake Schwab, and the requests and fills as the database has them."""

    def __init__(self, session_factory, **handler) -> None:
        self.session_factory = session_factory
        self.clock = FakeClock()
        self.schwab = FakeSchwab(self.clock)
        self.gate = Gate()
        self.handler = self.new_handler(**handler)

    def new_handler(self, **kwargs) -> PaperTradeHandler:
        health = HealthTracker("ingest")
        return PaperTradeHandler(
            self.session_factory,
            lambda: MonitoredBatchQuotes(SchwabMarketData(self.schwab, CALENDAR), health, timeout=1.0),
            self.gate,
            RateLimiter(60_000),
            CALENDAR,
            self.clock,
            **kwargs,
        )

    async def ask(
        self, side: TradeSide, symbol: str, shares: int | None, *, player: int = ALEX
    ) -> int:
        async with self.session_factory() as session:
            request_id = await PaperTradeRepository(session).request(
                player, symbol, side, shares, self.clock.now()
            )
            await session.commit()
        return request_id

    async def request(self, request_id: int):
        async with self.session_factory() as session:
            return await PaperTradeRepository(session).get(request_id)

    async def trade(self, side: TradeSide, symbol: str, shares: int | None, *, player: int = ALEX):
        """Ask, run one pass, and return the settled request."""
        request_id = await self.ask(side, symbol, shares, player=player)
        await self.handler.process_once()
        return await self.request(request_id)

    async def buy(self, symbol: str, shares: int, **kwargs):
        return await self.trade(TradeSide.BUY, symbol, shares, **kwargs)

    async def sell(self, symbol: str, shares: int | None, **kwargs):
        return await self.trade(TradeSide.SELL, symbol, shares, **kwargs)

    async def fills(self, player: int = ALEX):
        async with self.session_factory() as session:
            return await PaperTradeRepository(session).record(player)

    async def all_fills(self) -> int:
        async with self.session_factory() as session:
            return len((await session.scalars(select(PaperFillRow))).all())


async def list_stocks(session_factory, *symbols: str, day: date = date(2026, 10, 16)) -> None:
    listings = tuple(
        UniverseListing(
            symbol=symbol,
            security_name=symbol,
            exchange="Q",
            etf=symbol == "SPY",
            financial_status="N",
            cqs_symbol=None,
            nasdaq_symbol=None,
            optionable=False,
        )
        for symbol in symbols
    )
    async with session_factory() as session:
        await UniverseRepository(session).save(
            UniverseSnapshot(
                snapshot_date=day,
                as_of=eastern(day, 18, 5),
                counts=UniverseCounts(
                    nasdaq_listed=len(symbols), other_listed=0, options_symbols=0, cboe_symbols=0
                ),
                optionable_carried=False,
                listings=listings,
            )
        )
        await session.commit()


@pytest.fixture
async def desk(session_factory) -> Desk:
    await list_stocks(session_factory, "AAA", "BBB", "SPY", "NEW")
    return Desk(session_factory)


def refused(request, refusal: TradeRefusal):
    assert (request.state, request.refusal) == (TradeState.REFUSED, refusal)
    return request.facts


# --- fills -------------------------------------------------------------------


async def test_a_buy_fills_at_the_last_trade_and_opens_the_account(desk):
    request = await desk.buy("AAA", 10)

    assert request.state is TradeState.FILLED and request.settled_at == TEN
    (fill,) = await desk.fills()
    assert (fill.symbol, fill.side, fill.shares, fill.price) == ("AAA", TradeSide.BUY, 10, Decimal("20.5"))
    assert (fill.traded_at, fill.filled_at) == (TEN - timedelta(seconds=2), TEN)
    assert fill.spy_price == Decimal("600.25")
    assert desk.schwab.calls == [["AAA", "SPY"]]
    assert rebuild_account([fill]).cash == Decimal("9795")


async def test_spy_is_kept_with_the_first_fill_only(desk):
    await desk.buy("AAA", 1)
    await desk.buy("AAA", 1)

    assert desk.schwab.calls == [["AAA", "SPY"]] * 2  # one call each
    assert [fill.spy_price for fill in await desk.fills()] == [Decimal("600.25"), None]


async def test_an_account_opened_by_buying_spy_asks_for_it_once(desk):
    await desk.buy("SPY", 1)

    assert desk.schwab.calls == [["SPY"]]
    assert [fill.spy_price for fill in await desk.fills()] == [Decimal("600.25")]


@pytest.mark.parametrize("why", ["unknown", "unusable"])
async def test_an_account_does_not_open_without_spys_price(desk, why):
    if why == "unknown":
        del desk.schwab.prices["SPY"]
    else:
        desk.schwab.unusable = {"SPY"}

    refused(await desk.buy("AAA", 1), TradeRefusal.SCHWAB_FAILING)
    assert await desk.all_fills() == 0


async def test_an_open_account_trades_without_spys_price(desk):
    await desk.buy("AAA", 1)
    del desk.schwab.prices["SPY"]

    assert (await desk.buy("AAA", 1)).state is TradeState.FILLED


async def test_a_sell_takes_shares_and_all_takes_the_rest(desk):
    await desk.buy("AAA", 10)
    desk.schwab.prices["AAA"] = 30.0

    assert (await desk.sell("AAA", 4)).state is TradeState.FILLED
    assert (await desk.sell("AAA", None)).state is TradeState.FILLED

    fills = await desk.fills()
    assert [(f.side, f.shares) for f in fills[1:]] == [(TradeSide.SELL, 4), (TradeSide.SELL, 6)]
    account = rebuild_account(fills)
    assert (account.cash, dict(account.holdings)) == (Decimal("10095"), {})


async def test_the_whole_cash_can_go_into_one_stock(desk):
    assert (await desk.buy("BBB", 10)).state is TradeState.FILLED
    assert rebuild_account(await desk.fills()).cash == 0


async def test_each_player_has_their_own_cash_and_shares(desk):
    await desk.buy("BBB", 10, player=ALEX)

    assert (await desk.buy("BBB", 10, player=SAM)).state is TradeState.FILLED
    facts = refused(await desk.sell("AAA", 1, player=SAM), TradeRefusal.NOT_ENOUGH_SHARES)
    assert facts.shares_held == 0


# --- refusals ----------------------------------------------------------------


async def test_a_buy_the_cash_cannot_cover_is_refused(desk):
    facts = refused(await desk.buy("BBB", 11), TradeRefusal.NOT_ENOUGH_CASH)

    assert (facts.cost, facts.cash) == (Decimal("11000"), Decimal("10000"))
    assert await desk.all_fills() == 0


@pytest.mark.parametrize("shares", [11, None])
async def test_a_sell_of_more_than_is_held_is_refused(desk, shares):
    if shares is not None:
        await desk.buy("AAA", 10)

    facts = refused(await desk.sell("AAA", shares), TradeRefusal.NOT_ENOUGH_SHARES)

    assert facts.shares_held == (0 if shares is None else 10)
    assert await desk.all_fills() == (0 if shares is None else 1)


async def test_a_stock_outside_the_latest_universe_is_refused_without_asking_schwab(desk):
    await list_stocks(desk.session_factory, "BBB", day=date(2026, 10, 18))

    refused(await desk.buy("AAA", 1), TradeRefusal.UNKNOWN_STOCK)
    refused(await desk.buy("ZZZ", 1), TradeRefusal.UNKNOWN_STOCK)
    assert desk.schwab.calls == []


async def test_a_stock_schwab_does_not_know_is_refused(desk):
    refused(await desk.buy("NEW", 1), TradeRefusal.NO_QUOTE)


@pytest.mark.parametrize("failure", [500, 429, ConnectionError("down"), "unusable", "hangs"])
async def test_a_failing_schwab_refuses_the_trade(desk, failure):
    if failure == "unusable":
        desk.schwab.unusable = {"AAA"}
    elif failure == "hangs":
        desk.schwab.during_call = lambda: asyncio.sleep(30)
    else:
        desk.schwab.failure = failure

    refused(await desk.buy("AAA", 1), TradeRefusal.SCHWAB_FAILING)
    assert await desk.all_fills() == 0 and not desk.gate.dead


async def test_a_rejected_token_refuses_the_trade_and_closes_the_gate(desk):
    desk.schwab.failure = SchwabAuthError("refresh token rejected")

    refused(await desk.buy("AAA", 1), TradeRefusal.SCHWAB_SIGNED_OUT)
    assert len(desk.gate.trips) == 1


async def test_a_dead_token_refuses_the_trade_without_asking_schwab(desk):
    desk.gate.dead = True

    refused(await desk.buy("AAA", 1), TradeRefusal.SCHWAB_SIGNED_OUT)
    assert desk.schwab.calls == []


async def test_a_stock_that_last_traded_over_15_minutes_ago_is_refused(desk):
    desk.schwab.age = timedelta(minutes=15, seconds=1)
    facts = refused(await desk.buy("AAA", 1), TradeRefusal.STALE_PRICE)
    assert facts.traded_at == TEN - timedelta(minutes=15, seconds=1)

    desk.schwab.age = timedelta(minutes=15)
    assert (await desk.buy("AAA", 1)).state is TradeState.FILLED


async def test_a_quote_with_no_trade_time_is_refused(desk):
    desk.schwab.traded["AAA"] = None

    assert refused(await desk.buy("AAA", 1), TradeRefusal.STALE_PRICE).traded_at is None


async def test_a_trade_from_before_the_open_never_fills(desk):
    desk.clock.current = eastern(MONDAY, 9, 31)
    desk.schwab.traded["AAA"] = eastern(MONDAY, 9, 29)

    refused(await desk.buy("AAA", 1), TradeRefusal.NOT_TRADED_TODAY)


async def test_a_half_day_trades_until_its_close(desk):
    desk.clock.current = eastern(HALF_DAY, 12, 59)

    assert (await desk.buy("AAA", 1)).state is TradeState.FILLED


# --- the minute, and one at a time -------------------------------------------


async def test_a_request_a_minute_old_is_cancelled_and_never_fills(desk):
    request_id = await desk.ask(TradeSide.BUY, "AAA", 1)
    desk.clock.current += timedelta(seconds=60)

    await desk.new_handler().process_once()  # as after a restart of ingest
    await desk.handler.process_once()

    request = await desk.request(request_id)
    assert (request.state, request.settled_at) == (TradeState.CANCELLED, desk.clock.current)
    assert desk.schwab.calls == [] and await desk.all_fills() == 0


async def test_a_younger_request_still_fills_after_a_restart(desk):
    request_id = await desk.ask(TradeSide.BUY, "AAA", 1)
    desk.clock.current += timedelta(seconds=59)

    await desk.new_handler().process_once()

    assert (await desk.request(request_id)).state is TradeState.FILLED


async def test_a_quote_that_arrives_after_the_minute_fills_nothing(desk):
    async def slow() -> None:
        desk.clock.current += timedelta(seconds=61)

    desk.schwab.during_call = slow

    assert (await desk.buy("AAA", 1)).state is TradeState.CANCELLED
    assert await desk.all_fills() == 0


async def test_a_request_cancelled_while_its_quote_is_fetched_fills_nothing(desk):
    request_id = await desk.ask(TradeSide.BUY, "AAA", 1)

    async def cancel() -> None:
        async with desk.session_factory() as session:
            assert await PaperTradeRepository(session).cancel(request_id, TEN)
            await session.commit()

    desk.schwab.during_call = cancel

    await desk.handler.process_once()

    assert (await desk.request(request_id)).state is TradeState.CANCELLED
    assert await desk.all_fills() == 0


async def test_two_requests_at_once_cannot_spend_the_same_cash(desk):
    first = await desk.ask(TradeSide.BUY, "BBB", 6)
    second = await desk.ask(TradeSide.BUY, "BBB", 6)

    # Two handlers over the same rows, as an old and a new ingest would be.
    await asyncio.gather(desk.handler.process_once(), desk.new_handler().process_once())

    states = [(await desk.request(i)).state for i in (first, second)]
    assert sorted(states) == [TradeState.FILLED, TradeState.REFUSED]
    assert await desk.all_fills() == 1


async def test_two_passes_over_one_request_fill_it_once(desk):
    await desk.ask(TradeSide.BUY, "AAA", 1)

    await asyncio.gather(desk.handler.process_once(), desk.new_handler().process_once())
    await desk.handler.process_once()

    assert await desk.all_fills() == 1


async def test_requests_are_settled_in_the_order_they_were_made(desk):
    bought = await desk.ask(TradeSide.BUY, "AAA", 5)
    sold = await desk.ask(TradeSide.SELL, "AAA", 5)

    await desk.handler.process_once()

    assert [(await desk.request(i)).state for i in (bought, sold)] == [TradeState.FILLED] * 2


async def test_a_new_request_wakes_the_handler_without_waiting_for_the_poll(desk, migrated_db_url):
    handler = desk.new_handler(conninfo=psycopg_conninfo(migrated_db_url), poll_seconds=600)
    task = asyncio.create_task(handler.run())
    try:
        await asyncio.sleep(0.5)  # listening, and past its first pass
        request_id = await desk.ask(TradeSide.BUY, "AAA", 1)
        async with asyncio.timeout(10):
            while (await desk.request(request_id)).state is TradeState.REQUESTED:
                await asyncio.sleep(0.05)
    finally:
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task


async def test_a_lost_wake_up_only_delays_the_trade(desk):
    task = asyncio.create_task(desk.new_handler(poll_seconds=0.05).run())  # nothing listens
    try:
        request_id = await desk.ask(TradeSide.BUY, "AAA", 1)
        async with asyncio.timeout(10):
            while (await desk.request(request_id)).state is TradeState.REQUESTED:
                await asyncio.sleep(0.05)
    finally:
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task


# --- waiting trades ----------------------------------------------------------

FRIDAY = date(2026, 10, 16)
SUNDAY_EVENING = eastern(date(2026, 10, 18), 20, 0)
OPEN = eastern(MONDAY, 9, 30)


async def closes(desk, day: date = FRIDAY, **prices: float) -> None:
    async with desk.session_factory() as session:
        await DailyBarRepository(session).insert_many(
            [
                StoredDailyBar(
                    symbol=symbol,
                    session_date=day,
                    open=price,
                    high=price,
                    low=price,
                    close=price,
                    volume=1,
                    fetched_at=eastern(day, 18, 0),
                    adjusted=True,
                )
                for symbol, price in prices.items()
            ]
        )
        await session.commit()


async def evening(desk, **kwargs) -> None:
    """The clock on Sunday evening, with Friday's closes stored."""
    desk.clock.current = SUNDAY_EVENING
    await closes(desk, **(kwargs or {"AAA": 20.0, "BBB": 1000.0}))


async def open_at(desk, hour: int = 9, minute: int = 30, second: int = 5, day: date = MONDAY) -> None:
    """One pass at that time."""
    desk.clock.current = eastern(day, hour, minute, second)
    await desk.handler.process_once()


async def states(desk, *requests):
    return [(await desk.request(request.id)).state for request in requests]


async def notices(desk, player: int = ALEX):
    """The player's notices, the oldest first."""
    async with desk.session_factory() as session:
        found = await PaperNoticeRepository(session).since(player, eastern(date(2026, 1, 1), 0, 0))
    return found[::-1]


@pytest.mark.parametrize(
    ("now", "opens"),
    [
        (eastern(MONDAY, 9, 29, 59), eastern(MONDAY, 9, 30)),
        (eastern(MONDAY, 16, 0), eastern(date(2026, 10, 20), 9, 30)),
        (eastern(date(2026, 10, 24), 12, 0), eastern(date(2026, 10, 26), 9, 30)),
        (eastern(date(2026, 11, 26), 11, 0), eastern(HALF_DAY, 9, 30)),
        (eastern(HALF_DAY, 13, 0), eastern(date(2026, 11, 30), 9, 30)),
    ],
    ids=["before the open", "the close", "weekend", "holiday", "after a half day's close"],
)
async def test_a_trade_while_the_market_is_closed_waits_for_the_next_open(desk, now, opens):
    await closes(desk, AAA=20.0)
    desk.clock.current = now

    request = await desk.buy("AAA", 10)

    assert (request.state, request.opens_at, request.set_aside) == (TradeState.WAITING, opens, Decimal("200"))
    assert request.settled_at is None
    assert desk.schwab.calls == [] and await desk.all_fills() == 0


async def test_a_waiting_buy_is_judged_at_the_newest_stored_price(desk):
    await evening(desk)
    moment = eastern(date(2026, 10, 19), 8, 0)
    async with desk.session_factory() as session:
        repo = IntradayRepository(session)
        await repo.insert_readings(
            [
                IntradayReading(
                    polled_at=moment,
                    symbol="AAA",
                    price=25.5,
                    previous_close=None,
                    volume=1,
                    quote_time=moment,
                    origin=ReadingOrigin.LIVE,
                )
            ]
        )
        await repo.record_poll(IntradayPoll(polled_at=moment, asked=1, read=1, failed=0, completed_at=moment))
        await session.commit()
    desk.clock.current = eastern(MONDAY, 8, 30)

    request = await desk.buy("AAA", 2)
    assert request.set_aside == Decimal("51")
    assert (request.price_day, request.price_at) == (date(2026, 10, 19), moment)  # the reading's own

    facts = refused(await desk.buy("AAA", 1000), TradeRefusal.NOT_ENOUGH_CASH)
    assert (facts.price_day, facts.traded_at) == (date(2026, 10, 19), moment)


async def test_a_waiting_buy_without_a_stored_price_or_the_cash_is_refused(desk):
    await evening(desk)

    refused(await desk.buy("NEW", 1), TradeRefusal.NO_STORED_PRICE)
    facts = refused(await desk.buy("BBB", 11), TradeRefusal.NOT_ENOUGH_CASH)
    assert (facts.cost, facts.cash, facts.set_aside) == (Decimal("11000"), Decimal("10000"), None)
    refused(await desk.buy("ZZZ", 1), TradeRefusal.UNKNOWN_STOCK)


async def test_waiting_buys_share_the_cash_and_cannot_spend_a_waiting_sells_proceeds(desk):
    await desk.buy("BBB", 5)  # leaves $5,000
    await evening(desk)

    assert (await desk.sell("BBB", 5)).state is TradeState.WAITING
    assert (await desk.buy("BBB", 4)).state is TradeState.WAITING  # sets $4,000 aside
    facts = refused(await desk.buy("BBB", 2), TradeRefusal.NOT_ENOUGH_CASH)
    assert (facts.cost, facts.cash, facts.set_aside) == (Decimal("2000"), Decimal("1000"), Decimal("4000"))


async def test_a_waiting_sell_sets_its_shares_aside_and_all_takes_the_rest(desk):
    await desk.buy("AAA", 10)
    await evening(desk)

    assert (await desk.sell("AAA", 4)).state is TradeState.WAITING
    facts = refused(await desk.sell("AAA", 7), TradeRefusal.NOT_ENOUGH_SHARES)
    assert (facts.shares_held, facts.shares_set_aside) == (10, 4)
    rest = await desk.sell("AAA", None)
    assert (rest.state, rest.shares, rest.set_aside) == (TradeState.WAITING, 6, None)
    refused(await desk.sell("AAA", None), TradeRefusal.NOT_ENOUGH_SHARES)


async def test_a_trade_at_the_live_price_cannot_take_what_a_waiting_trade_set_aside(desk):
    await desk.buy("AAA", 10)  # leaves $9,795
    await evening(desk)
    await desk.sell("AAA", 8)
    await desk.buy("BBB", 9)  # sets $9,000 aside
    # Neither has a price from this session yet, so both still wait.
    desk.schwab.traded = dict.fromkeys(["AAA", "BBB"], eastern(FRIDAY, 15, 59))
    await open_at(desk)
    desk.schwab.traded = {}

    facts = refused(await desk.buy("AAA", 40), TradeRefusal.NOT_ENOUGH_CASH)
    assert (facts.cash, facts.set_aside) == (Decimal("795"), Decimal("9000"))
    facts = refused(await desk.sell("AAA", 3), TradeRefusal.NOT_ENOUGH_SHARES)
    assert (facts.shares_held, facts.shares_set_aside) == (10, 8)
    assert (await desk.sell("AAA", None)).state is TradeState.FILLED
    assert rebuild_account(await desk.fills()).shares_of("AAA") == 8


async def test_a_waiting_trade_fills_at_the_first_trade_of_the_session(desk):
    await evening(desk)
    request = await desk.buy("AAA", 10)

    desk.clock.current = eastern(MONDAY, 9, 29, 55)
    await desk.handler.process_once()
    assert desk.schwab.calls == []  # not before the open

    desk.schwab.traded["AAA"] = eastern(MONDAY, 9, 29, 59)  # pre-market
    await open_at(desk)
    assert await states(desk, request) == [TradeState.WAITING]

    desk.schwab.traded["AAA"] = eastern(MONDAY, 9, 30, 40)
    await open_at(desk, second=50)
    assert len(desk.schwab.calls) == 1  # once a minute

    await open_at(desk, minute=31)

    assert desk.schwab.calls == [["SPY", "AAA"]] * 2
    assert await states(desk, request) == [TradeState.FILLED]
    (fill,) = await desk.fills()
    assert (fill.price, fill.shares, fill.spy_price) == (Decimal("20.5"), 10, Decimal("600.25"))
    assert (fill.traded_at, fill.filled_at) == (eastern(MONDAY, 9, 30, 40), eastern(MONDAY, 9, 31, 5))
    (notice,) = await notices(desk)
    assert (notice.kind, notice.symbol, notice.facts.shares) == (NoticeKind.WAITING_FILLED, "AAA", 10)
    assert (notice.facts.price, notice.facts.traded_at) == (Decimal("20.5"), fill.traded_at)


async def test_the_waiting_trades_are_quoted_in_one_call_and_filled_in_the_order_placed(desk):
    await desk.buy("BBB", 5)  # leaves $5,000
    await evening(desk)
    sold = await desk.sell("BBB", 5)
    first = await desk.buy("AAA", 100)  # sets $2,000 aside
    second = await desk.buy("AAA", 150)  # sets the other $3,000 aside
    other = await desk.buy("AAA", 1, player=SAM)
    desk.schwab.calls.clear()
    desk.schwab.prices["AAA"] = 36.0  # far above overnight, but at no split ratio

    await open_at(desk)

    assert desk.schwab.calls == [["SPY", "BBB", "AAA"]]
    # The sale's $5,000 is free by the time the first buy is settled.
    assert await states(desk, sold, first, second, other) == [TradeState.FILLED] * 4
    assert rebuild_account(await desk.fills()).cash == 1_000


async def test_a_buy_above_its_set_aside_cash_takes_the_free_cash(desk):
    await evening(desk)
    request = await desk.buy("AAA", 100)
    desk.schwab.prices["AAA"] = 85.0

    await open_at(desk)

    assert await states(desk, request) == [TradeState.FILLED]


async def test_a_buy_that_free_cash_cannot_cover_is_cancelled_whole(desk):
    await evening(desk)
    first = await desk.buy("AAA", 100)  # sets $2,000 aside
    second = await desk.buy("AAA", 400)  # sets the other $8,000 aside
    desk.schwab.prices["AAA"] = 25.0

    await open_at(desk)

    # The first may not use what the second set aside, and so misses by $500.
    assert await states(desk, first, second) == [TradeState.CANCELLED, TradeState.FILLED]
    cancelled, filled = await notices(desk)
    assert (cancelled.kind, filled.kind) == (NoticeKind.WAITING_NOT_ENOUGH_CASH, NoticeKind.WAITING_FILLED)
    assert (cancelled.facts.price, cancelled.facts.short_by) == (Decimal("25"), Decimal("500"))
    assert [f.shares for f in await desk.fills()] == [400]


async def test_a_trade_with_no_price_by_the_close_is_cancelled(desk):
    await evening(desk)
    request = await desk.buy("AAA", 1)
    desk.schwab.traded["AAA"] = eastern(FRIDAY, 15, 59)

    await open_at(desk, 15, 59)
    assert await states(desk, request) == [TradeState.WAITING]
    await open_at(desk, 16, 0, 0)
    await open_at(desk, 16, 1)

    assert await states(desk, request) == [TradeState.CANCELLED]
    assert await desk.all_fills() == 0
    (notice,) = await notices(desk)
    assert (notice.kind, notice.facts.shares) == (NoticeKind.WAITING_NO_PRICE, 1)


async def test_a_half_day_fills_until_its_close_and_cancels_at_it(desk):
    await closes(desk, date(2026, 11, 25), AAA=20.0, BBB=1000.0)
    desk.clock.current = eastern(date(2026, 11, 26), 12, 0)
    early = await desk.buy("AAA", 1)
    unpriced = await desk.buy("BBB", 1, player=SAM)
    desk.schwab.traded["AAA"] = eastern(HALF_DAY, 12, 58)
    desk.schwab.traded["BBB"] = eastern(date(2026, 11, 25), 15, 59)

    await open_at(desk, 12, 59, day=HALF_DAY)
    assert await states(desk, early, unpriced) == [TradeState.FILLED, TradeState.WAITING]
    await open_at(desk, 13, 0, 0, day=HALF_DAY)

    assert await states(desk, unpriced) == [TradeState.CANCELLED]
    (notice,) = await notices(desk, SAM)
    assert notice.kind is NoticeKind.WAITING_NO_PRICE

    after = await desk.buy("AAA", 1)
    assert (after.state, after.opens_at) == (TradeState.WAITING, eastern(date(2026, 11, 30), 9, 30))


async def test_a_waiting_sell_of_shares_no_longer_held_is_cancelled(desk):
    await desk.buy("AAA", 10)
    await evening(desk)
    waiting = await desk.sell("AAA", 8)
    # Shares taken from under it, as a closed position would.
    async with desk.session_factory() as session:
        repo = PaperTradeRepository(session)
        taken = await repo.request(ALEX, "AAA", TradeSide.SELL, 5, desk.clock.now())
        await repo.fill(
            PaperFill(
                request_id=taken,
                player_id=ALEX,
                symbol="AAA",
                side=TradeSide.SELL,
                shares=5,
                price=Decimal("20"),
                traded_at=desk.clock.now(),
                filled_at=desk.clock.now(),
            )
        )
        await session.commit()

    await open_at(desk)

    assert await states(desk, waiting) == [TradeState.CANCELLED]
    (notice,) = await notices(desk)
    assert (notice.kind, notice.facts.shares) == (NoticeKind.WAITING_NOT_ENOUGH_SHARES, 8)
    assert rebuild_account(await desk.fills()).shares_of("AAA") == 5


async def test_a_waiting_trade_fills_once_schwab_is_back_in_that_session(desk):
    await evening(desk)
    request = await desk.buy("AAA", 1)

    desk.schwab.failure = 500
    await open_at(desk)
    desk.gate.dead = True
    desk.schwab.calls.clear()
    await open_at(desk, 10, 0)
    assert desk.schwab.calls == [] and await states(desk, request) == [TradeState.WAITING]

    desk.gate.dead, desk.schwab.failure = False, None
    await open_at(desk, 10, 0, 30)

    assert await states(desk, request) == [TradeState.FILLED]


async def test_a_rejected_token_at_the_open_closes_the_gate_and_the_trade_waits(desk):
    await evening(desk)
    request = await desk.buy("AAA", 1)
    desk.schwab.failure = SchwabAuthError("refresh token rejected")

    await open_at(desk)

    assert len(desk.gate.trips) == 1 and await states(desk, request) == [TradeState.WAITING]


async def test_an_account_does_not_open_at_a_waiting_fill_without_spys_price(desk):
    await evening(desk)
    request = await desk.buy("AAA", 1)
    del desk.schwab.prices["SPY"]

    await open_at(desk)

    assert await states(desk, request) == [TradeState.WAITING]
    assert await desk.all_fills() == 0 and await notices(desk) == []


async def test_a_restart_never_fills_a_waiting_trade_twice(desk):
    await evening(desk)
    request = await desk.buy("AAA", 1)
    desk.clock.current = eastern(MONDAY, 9, 30, 5)

    # Two handlers over the same rows, as an old and a new ingest would be.
    await asyncio.gather(desk.handler.process_once(), desk.new_handler().process_once())
    await desk.new_handler().process_once()

    assert await states(desk, request) == [TradeState.FILLED]
    assert await desk.all_fills() == 1 and len(await notices(desk)) == 1


async def test_a_trade_cancelled_while_its_quote_is_fetched_does_not_fill(desk):
    await evening(desk)
    request = await desk.buy("AAA", 1)

    async def cancel() -> None:
        async with desk.session_factory() as session:
            assert await PaperTradeRepository(session).cancel_waiting(request.id, desk.clock.now())
            await session.commit()

    desk.schwab.during_call = cancel

    await open_at(desk)

    assert await states(desk, request) == [TradeState.CANCELLED]
    assert await desk.all_fills() == 0 and await notices(desk) == []


async def test_the_bots_minute_does_not_cancel_a_waiting_trade(desk):
    await evening(desk)
    request = await desk.buy("AAA", 1)

    async with desk.session_factory() as session:
        assert not await PaperTradeRepository(session).cancel(request.id, desk.clock.now())


async def test_a_request_whose_quote_arrives_after_the_close_waits(desk):
    await closes(desk, AAA=20.0)
    desk.clock.current = eastern(MONDAY, 15, 59, 59)

    async def close() -> None:
        desk.clock.current = eastern(MONDAY, 16, 0, 1)

    desk.schwab.during_call = close

    assert (await desk.buy("AAA", 1)).state is TradeState.WAITING
    assert await desk.all_fills() == 0


# --- stocks that leave the listings -------------------------------------------

# The five sessions of the week after MONDAY's fills.
EVENINGS = [date(2026, 10, day) for day in (19, 20, 21, 22, 23)]


async def snapshots_without(desk, symbol: str, days: list[date]) -> None:
    for day in days:
        await list_stocks(desk.session_factory, *({"AAA", "BBB", "SPY", "NEW"} - {symbol}), day=day)


async def close_vanished(desk) -> None:
    desk.clock.current = eastern(EVENINGS[-1], 18, 5)
    await close_vanished_positions(desk.session_factory, desk.clock)


async def record(desk, player: int = ALEX):
    async with desk.session_factory() as session:
        return await PaperTradeRepository(session).record(player)


async def test_a_stock_missing_from_five_snapshots_is_closed_at_its_last_stored_price(desk):
    await desk.buy("AAA", 10)
    await desk.buy("BBB", 1)
    await desk.buy("AAA", 3, player=SAM)
    await closes(desk, MONDAY, AAA=25.5)
    await snapshots_without(desk, "AAA", EVENINGS)

    await close_vanished(desk)

    account = rebuild_account(await record(desk))
    assert account.cash == Decimal(10_000) - Decimal("20.5") * 10 - 1000 + Decimal("25.5") * 10
    assert set(account.holdings) == {"BBB"}
    assert rebuild_account(await record(desk, SAM)).cash == Decimal(10_000) - Decimal("61.5") + Decimal("76.5")
    closed = (await record(desk))[-1]
    assert isinstance(closed, ClosedPosition)
    assert (closed.symbol, closed.shares, closed.price) == ("AAA", 10, Decimal("25.5"))
    assert (closed.price_day, closed.price_at) == (MONDAY, None)
    [notice] = await notices(desk)
    assert (notice.kind, notice.symbol) == (NoticeKind.POSITION_CLOSED, "AAA")
    assert (notice.facts.shares, notice.facts.price, notice.facts.price_day) == (10, Decimal("25.5"), MONDAY)
    assert len(await notices(desk, SAM)) == 1
    assert await desk.all_fills() == 3  # a close is no fill, so nothing is posted for it


async def test_a_stock_missing_from_four_snapshots_and_then_back_is_kept(desk):
    await desk.buy("AAA", 10)
    await snapshots_without(desk, "AAA", EVENINGS[:4])

    await close_vanished(desk)
    await list_stocks(desk.session_factory, "AAA", "SPY", day=EVENINGS[4])
    await close_vanished(desk)

    assert set(rebuild_account(await record(desk)).holdings) == {"AAA"}
    assert await notices(desk) == []


async def test_a_stock_that_returns_starts_again_from_zero(desk):
    await desk.buy("AAA", 10)
    await snapshots_without(desk, "AAA", EVENINGS[:4])
    await list_stocks(desk.session_factory, "AAA", "SPY", day=EVENINGS[4])
    await snapshots_without(desk, "AAA", [date(2026, 10, day) for day in (26, 27, 28, 29)])

    await close_vanished(desk)

    assert set(rebuild_account(await record(desk)).holdings) == {"AAA"}


async def test_a_night_with_no_snapshot_does_not_count(desk):
    await desk.buy("AAA", 10)
    # Five sessions have passed, one of them without a stored snapshot.
    await snapshots_without(desk, "AAA", [*EVENINGS[:2], *EVENINGS[3:]])

    await close_vanished(desk)
    assert set(rebuild_account(await record(desk)).holdings) == {"AAA"}

    await snapshots_without(desk, "AAA", [date(2026, 10, 26)])
    await close_vanished(desk)
    assert rebuild_account(await record(desk)).holdings == {}


async def test_nothing_is_closed_while_fewer_than_five_snapshots_are_stored(session_factory):
    await list_stocks(session_factory, "AAA", "SPY")
    desk = Desk(session_factory)
    await desk.buy("AAA", 10)
    await snapshots_without(desk, "AAA", EVENINGS[:3])

    await close_vanished(desk)

    assert set(rebuild_account(await record(desk)).holdings) == {"AAA"}


async def test_a_position_is_closed_once(desk):
    await desk.buy("AAA", 10)
    await snapshots_without(desk, "AAA", EVENINGS)

    await close_vanished(desk)
    await close_vanished(desk)

    assert len(await record(desk)) == 2
    assert len(await notices(desk)) == 1


async def test_every_holder_is_closed_at_the_last_stored_price_even_after_a_newer_fill(desk):
    await closes(desk, FRIDAY, AAA=12.0)
    await desk.buy("AAA", 10)  # at 20.5, newer than the stored close
    await desk.buy("AAA", 4, player=SAM)
    await snapshots_without(desk, "AAA", EVENINGS)

    await close_vanished(desk)

    for player in (ALEX, SAM):
        closed = (await record(desk, player))[-1]
        assert (closed.price, closed.price_day, closed.price_at) == (Decimal("12"), FRIDAY, None)


async def test_with_no_stored_price_every_holder_is_closed_at_the_latest_fill(desk):
    await desk.buy("AAA", 10)
    desk.schwab.prices["AAA"] = 22.0
    desk.clock.current = eastern(MONDAY, 11, 0)
    await desk.buy("AAA", 4, player=SAM)
    await snapshots_without(desk, "AAA", EVENINGS)

    await close_vanished(desk)

    for player in (ALEX, SAM):
        closed = (await record(desk, player))[-1]
        assert (closed.price, closed.price_day) == (Decimal("22"), MONDAY)
    assert closed.price_at == eastern(MONDAY, 11, 0) - timedelta(seconds=2)


async def test_a_held_stock_that_is_not_listed_cannot_be_traded_before_it_is_closed(desk):
    await desk.buy("AAA", 10)
    await snapshots_without(desk, "AAA", EVENINGS[:1])
    desk.clock.current = eastern(EVENINGS[1], 10, 0)

    refused(await desk.sell("AAA", None), TradeRefusal.UNKNOWN_STOCK)
    refused(await desk.buy("AAA", 1), TradeRefusal.UNKNOWN_STOCK)


async def test_a_waiting_trade_whose_stock_drops_out_of_the_listings_does_not_fill(desk):
    await evening(desk)
    gone = await desk.buy("AAA", 2)
    listed = await desk.buy("BBB", 1)
    await list_stocks(desk.session_factory, "BBB", "SPY", day=MONDAY - timedelta(days=1))

    await open_at(desk)

    assert await states(desk, gone, listed) == [TradeState.CANCELLED, TradeState.FILLED]
    cancelled = (await notices(desk))[0]
    assert (cancelled.kind, cancelled.symbol) == (NoticeKind.WAITING_NOT_LISTED, "AAA")


async def test_waiting_trades_on_a_closed_stock_are_cancelled(desk):
    await desk.buy("AAA", 10)
    await desk.buy("BBB", 1, player=SAM)
    await evening(desk)
    holders_sell = await desk.sell("AAA", None)
    others_buy = await desk.buy("AAA", 2, player=SAM)
    kept = await desk.sell("BBB", None, player=SAM)
    await snapshots_without(desk, "AAA", EVENINGS)

    await close_vanished(desk)

    assert await states(desk, holders_sell, others_buy, kept) == [
        TradeState.CANCELLED,
        TradeState.CANCELLED,
        TradeState.WAITING,
    ]
    [mine] = await notices(desk)  # one message for the holder, saying both
    assert (mine.kind, mine.facts.waiting_cancelled) == (NoticeKind.POSITION_CLOSED, True)
    [theirs] = await notices(desk, SAM)
    assert (theirs.kind, theirs.facts.side, theirs.facts.shares) == (NoticeKind.WAITING_NOT_LISTED, TradeSide.BUY, 2)


async def test_a_rename_leaves_the_cash_to_buy_the_new_ticker(desk):
    await desk.buy("AAA", 10)
    await snapshots_without(desk, "AAA", EVENINGS)
    await close_vanished(desk)
    desk.clock.current = eastern(date(2026, 10, 26), 10, 0)

    assert (await desk.buy("NEW", 2)).refusal is TradeRefusal.NO_QUOTE  # not yet quoted
    desk.schwab.prices["NEW"] = 20.5
    assert (await desk.buy("NEW", 10)).state is TradeState.FILLED

    account = rebuild_account(await record(desk))
    assert account.shares_of("NEW") == 10 and account.cash == Decimal(10_000) - 205


# --- splits: what puts a stock on hold ----------------------------------------


async def holds(desk):
    async with desk.session_factory() as session:
        return await PaperSplitRepository(session).holds()


@pytest.mark.parametrize(
    ("stored", "previous_close"),
    [(30.0, 20.0), (41.0, 41.0), (41.0, None), (41.0, 20.5)],
    ids=["previous close 3-for-2 away", "price at a split ratio", "price alone", "both"],
)
async def test_a_quote_that_looks_like_a_split_refuses_the_trade_and_holds_the_stock(desk, stored, previous_close):
    await closes(desk, AAA=stored)
    if previous_close is not None:
        desk.schwab.previous_close["AAA"] = previous_close

    refused(await desk.buy("AAA", 1), TradeRefusal.ON_HOLD)

    assert (await holds(desk))["AAA"] == SplitHold(
        symbol="AAA", day=MONDAY, price=Decimal(str(stored)), price_day=FRIDAY
    )
    assert await desk.all_fills() == 0
    # Once held, it is refused without asking Schwab, for the rest of the day and after the close.
    calls = len(desk.schwab.calls)
    desk.schwab.previous_close.clear()
    refused(await desk.sell("AAA", None), TradeRefusal.ON_HOLD)
    desk.clock.current = eastern(MONDAY, 17, 0)
    refused(await desk.buy("AAA", 1), TradeRefusal.ON_HOLD)
    assert len(desk.schwab.calls) == calls


@pytest.mark.parametrize(
    ("stored", "previous_close"),
    [(20.3, 20.0), (23.0, 20.0), (30.0, 30.0), (13.4, 13.4)],
    ids=["a small difference", "15 percent apart", "down by a third", "up by half"],
)
async def test_a_quote_without_a_sign_of_a_split_fills(desk, stored, previous_close):
    await closes(desk, AAA=stored)
    desk.schwab.previous_close["AAA"] = previous_close

    assert (await desk.buy("AAA", 1)).state is TradeState.FILLED

    assert await holds(desk) == {}


async def test_a_close_older_than_the_session_before_is_no_sign_of_a_split(desk):
    await closes(desk, date(2026, 10, 15), AAA=41.0)
    desk.schwab.previous_close["AAA"] = 19.0

    assert (await desk.buy("AAA", 1)).state is TradeState.FILLED

    assert await holds(desk) == {}


async def test_a_waiting_trade_on_a_held_stock_neither_fills_nor_runs_out(desk):
    await desk.buy("AAA", 10)
    await evening(desk, AAA=41.0, BBB=1000.0)
    desk.clock.current = eastern(date(2026, 10, 19), 20, 0)
    await closes(desk, MONDAY, AAA=41.0, BBB=1000.0)
    sell = await desk.sell("AAA", None)
    buy = await desk.buy("AAA", 2)
    other = await desk.buy("BBB", 1)
    tuesday = date(2026, 10, 20)

    await open_at(desk, day=tuesday)
    calls = len(desk.schwab.calls)
    await open_at(desk, 10, 0, day=tuesday)
    await open_at(desk, 17, 0, day=tuesday)

    assert await states(desk, sell, buy, other) == [TradeState.WAITING, TradeState.WAITING, TradeState.FILLED]
    assert set(await holds(desk)) == {"AAA"}
    assert len(desk.schwab.calls) == calls  # nothing left to quote for
    assert [notice.kind for notice in await notices(desk)] == [NoticeKind.WAITING_FILLED]


async def test_a_held_stock_that_leaves_the_listings_is_closed_at_its_last_good_price(desk):
    await desk.buy("AAA", 10)
    await closes(desk, AAA=41.0)
    refused(await desk.sell("AAA", None), TradeRefusal.ON_HOLD)
    await snapshots_without(desk, "AAA", EVENINGS)

    await close_vanished(desk)

    closed = (await record(desk))[-1]
    assert (closed.shares, closed.price, closed.price_day, closed.price_at) == (10, Decimal("41"), FRIDAY, None)
    assert await holds(desk) == {}
