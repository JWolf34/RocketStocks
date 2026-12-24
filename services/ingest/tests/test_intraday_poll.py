"""One poll of the intraday job against a real database, the real exchange calendar and the
real Schwab adapter over a fake schwab-py client: the marks it polls, what it stores, how
failures are counted and pinged, and that a mark is polled once or not at all."""

from datetime import UTC, date, datetime, timedelta
from decimal import Decimal

import pytest
from authlib.integrations.base_client import OAuthError
from sqlalchemy import select

from rs_domain import (
    EASTERN,
    PaperFill,
    ReadingOrigin,
    StoredDailyBar,
    TradeSide,
    UniverseCounts,
    UniverseListing,
    UniverseSnapshot,
)
from rs_ingest.intraday_poll import MAX_LATE, QUOTE_BATCH_SIZE, poll_intraday
from rs_ingest.rate_limit import RateLimiter
from rs_observability import HealthTracker, SourceFailed
from rs_persistence import (
    DailyBarRepository,
    IntradayPollRow,
    IntradayReadingRow,
    PaperSplitRepository,
    PaperTradeRepository,
    UniverseRepository,
)
from rs_sources import ExchangeCalendar
from rs_sources.schwab import SchwabAuthError, SchwabMarketData

CALENDAR = ExchangeCalendar()


def eastern(day: date, hour: int, minute: int) -> datetime:
    return datetime(day.year, day.month, day.day, hour, minute, tzinfo=EASTERN).astimezone(UTC)


MONDAY = date(2026, 10, 19)
TEN = eastern(MONDAY, 10, 0)
HALF_DAY = date(2026, 11, 27)  # closes 13:00 ET
THANKSGIVING = date(2026, 11, 26)


class FakeClock:
    def __init__(self, now: datetime) -> None:
        self.current = now

    def now(self) -> datetime:
        return self.current


class FakeResponse:
    def __init__(self, payload, status_code=200):
        self.status_code = status_code
        self._payload = payload

    def json(self):
        return self._payload


class FakeSchwab:
    """schwab-py's get_quotes over a scripted market: every symbol asked is quoted unless it
    is `unknown`, has an `entries` override (None leaves it out), or its call is `failing`."""

    def __init__(self) -> None:
        self.calls: list[list[str]] = []
        self.unknown: set[str] = set()
        self.entries: dict[str, dict | None] = {}
        self.failing: dict[int, int | Exception] = {}  # call number -> status or error

    async def get_quotes(self, symbols):
        self.calls.append(list(symbols))
        failure = self.failing.get(len(self.calls))
        if isinstance(failure, Exception):
            raise failure
        if failure is not None:
            return FakeResponse({}, status_code=failure)
        payload: dict = {}
        for symbol in symbols:
            if symbol in self.unknown:
                payload.setdefault("errors", {"invalidSymbols": []})["invalidSymbols"].append(symbol)
                continue
            entry = self.entries.get(symbol, quote_entry())
            if entry is not None:
                payload[symbol] = entry
        return FakeResponse(payload)


def quote_entry(**overrides) -> dict:
    quote = {
        "lastPrice": 20.5,
        "closePrice": 20.0,
        "totalVolume": 1_000,
        "quoteTime": int((TEN - timedelta(seconds=5)).timestamp() * 1000),
    }
    return {"quote": {**quote, **overrides}}


@pytest.fixture
def seed_universe(session_factory):
    async def seed(*symbols: str) -> None:
        listings = tuple(
            UniverseListing(
                symbol=symbol,
                security_name=symbol,
                exchange="Q",
                etf=False,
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
                    snapshot_date=date(2026, 10, 16),
                    as_of=eastern(date(2026, 10, 16), 18, 5),
                    counts=UniverseCounts(
                        nasdaq_listed=len(symbols), other_listed=0, options_symbols=0, cboe_symbols=0
                    ),
                    optionable_carried=False,
                    listings=listings,
                )
            )
            await session.commit()

    return seed


class Poller:
    def __init__(self, session_factory) -> None:
        self.session_factory = session_factory
        self.schwab = FakeSchwab()
        self.clock = FakeClock(TEN)
        self.health = HealthTracker("ingest")

    async def poll(self, now: datetime | None = None) -> None:
        if now is not None:
            self.clock.current = now
        await poll_intraday(
            session_factory=self.session_factory,
            source=SchwabMarketData(self.schwab, CALENDAR),
            limiter=RateLimiter(60_000),
            calendar=CALENDAR,
            clock=self.clock,
            health=self.health,
        )

    async def readings(self) -> dict[tuple[datetime, str], IntradayReadingRow]:
        async with self.session_factory() as session:
            rows = await session.scalars(select(IntradayReadingRow))
            return {(row.polled_at, row.symbol): row for row in rows}

    async def records(self) -> list[tuple[datetime, int, int, int]]:
        async with self.session_factory() as session:
            rows = await session.scalars(select(IntradayPollRow).order_by(IntradayPollRow.polled_at))
            return [(row.polled_at, row.asked, row.read, row.failed) for row in rows]


@pytest.fixture
def poller(session_factory) -> Poller:
    return Poller(session_factory)


async def test_a_poll_stores_a_live_reading_of_the_universe_and_spy(poller, seed_universe, notices):
    await seed_universe("AAPL", "BRK.B")

    await poller.poll(TEN + timedelta(seconds=1))

    assert poller.schwab.calls == [["SPY", "AAPL", "BRK/B"]]
    readings = await poller.readings()
    assert sorted(symbol for _, symbol in readings) == ["AAPL", "BRK.B", "SPY"]
    row = readings[TEN, "BRK.B"]
    assert (row.price, row.previous_close, row.volume) == (20.5, 20.0, 1_000)
    assert row.quote_time == TEN - timedelta(seconds=5)
    assert row.origin == ReadingOrigin.LIVE
    assert await poller.records() == [(TEN, 3, 3, 0)]
    assert notices == []


async def test_spy_listed_in_the_universe_is_asked_once(poller, seed_universe):
    await seed_universe("AAPL", "SPY")

    await poller.poll()

    assert poller.schwab.calls == [["SPY", "AAPL"]]


@pytest.mark.parametrize(
    ("now", "polled"),
    [
        (eastern(MONDAY, 9, 30), False),  # the open itself
        (eastern(MONDAY, 9, 45), True),  # the first mark
        (eastern(MONDAY, 16, 0), True),  # the close
        (eastern(MONDAY, 16, 15), False),
        (eastern(HALF_DAY, 13, 0), True),
        (eastern(HALF_DAY, 13, 15), False),
        (eastern(THANKSGIVING, 11, 0), False),
        (eastern(date(2026, 10, 17), 11, 0), False),  # a Saturday
    ],
)
async def test_only_the_marks_of_a_session_are_polled(poller, now, polled):
    await poller.poll(now)

    assert bool(poller.schwab.calls) is polled
    assert [record[0] for record in await poller.records()] == ([now] if polled else [])


async def test_a_late_run_does_not_catch_a_missed_mark_up(poller):
    await poller.poll(TEN + MAX_LATE + timedelta(seconds=1))

    assert poller.schwab.calls == []
    assert await poller.records() == []


async def test_a_rerun_of_a_mark_asks_and_stores_nothing(poller, seed_universe):
    await seed_universe("AAPL")
    await poller.poll()
    poller.schwab.entries["AAPL"] = quote_entry(lastPrice=99.0)

    await poller.poll(TEN + timedelta(minutes=1))

    assert len(poller.schwab.calls) == 1
    assert (await poller.readings())[TEN, "AAPL"].price == 20.5
    assert len(await poller.records()) == 1


async def test_stocks_without_a_usable_quote_are_unobserved_and_counted(poller, seed_universe):
    symbols = ["BAD", "GONE", "IDLE", "NOCLOSE", "UNKNOWN"]
    await seed_universe(*symbols)
    poller.schwab.entries = {
        "BAD": quote_entry(totalVolume=None),
        "GONE": None,  # neither quoted nor called unknown
        "IDLE": quote_entry(totalVolume=0),
        "NOCLOSE": quote_entry(closePrice=0),
    }
    poller.schwab.unknown = {"UNKNOWN"}

    with pytest.raises(SourceFailed):  # 2 of 6 failed
        await poller.poll()

    readings = await poller.readings()
    assert sorted(symbol for _, symbol in readings) == ["IDLE", "NOCLOSE", "SPY"]
    assert readings[TEN, "IDLE"].volume == 0
    assert readings[TEN, "NOCLOSE"].previous_close is None
    assert await poller.records() == [(TEN, 6, 3, 2)]


async def test_a_failing_poll_pings_once_and_once_again_on_recovery(poller, seed_universe, notices):
    await seed_universe(*[f"S{n:03}" for n in range(QUOTE_BATCH_SIZE)])  # two calls, with SPY
    poller.schwab.failing = {1: 502, 3: ConnectionError()}

    with pytest.raises(SourceFailed):
        await poller.poll()
    with pytest.raises(SourceFailed):
        await poller.poll(TEN + timedelta(minutes=15))
    await poller.poll(TEN + timedelta(minutes=30))

    assert await poller.records() == [
        (TEN, 201, 1, 200),
        (TEN + timedelta(minutes=15), 201, 1, 200),
        (TEN + timedelta(minutes=30), 201, 201, 0),
    ]
    assert notices == [
        "Schwab intraday quotes is failing (200 of 201 stock quotes failed). See the ingest logs.",
        "Schwab intraday quotes recovered.",
    ]


async def test_a_few_failed_stocks_ping_nothing(poller, seed_universe, notices):
    await seed_universe(*[f"S{n:02}" for n in range(39)])
    poller.schwab.entries = {"S00": quote_entry(lastPrice=0), "S01": quote_entry(quoteTime=0)}

    await poller.poll()  # 2 of 40 is 5%

    assert await poller.records() == [(TEN, 40, 38, 2)]
    assert notices == []


async def test_a_429_stops_the_poll_and_counts_the_rest_as_failed(poller, seed_universe, notices):
    await seed_universe(*[f"S{n:03}" for n in range(3 * QUOTE_BATCH_SIZE - 1)])
    poller.schwab.failing = {2: 429}

    with pytest.raises(SourceFailed):
        await poller.poll()

    assert len(poller.schwab.calls) == 2
    assert await poller.records() == [(TEN, 600, 200, 400)]
    assert len(notices) == 1


async def test_a_dead_token_stores_nothing(poller, seed_universe):
    await seed_universe("AAPL")
    poller.schwab.failing = {1: OAuthError(error="invalid_grant")}

    with pytest.raises(SchwabAuthError):
        await poller.poll()

    assert await poller.readings() == {}
    assert await poller.records() == []


@pytest.mark.parametrize("stored", [41.0, 2.05], ids=["a split", "a reverse split"])
async def test_a_held_stock_that_looks_split_goes_on_hold_and_no_other(poller, seed_universe, session_factory, stored):
    await seed_universe("AAPL", "MSFT")
    async with session_factory() as session:
        trades = PaperTradeRepository(session)
        request_id = await trades.request(7, "AAPL", TradeSide.BUY, 1, TEN)
        await trades.fill(
            PaperFill(
                request_id=request_id, player_id=7, symbol="AAPL", side=TradeSide.BUY, shares=1,
                price=Decimal(41), traded_at=TEN, filled_at=TEN,
            )
        )
        await DailyBarRepository(session).insert_many(
            [
                StoredDailyBar(
                    symbol=symbol, session_date=date(2026, 10, 16), open=stored, high=stored, low=stored, close=stored,
                    volume=1, fetched_at=TEN, adjusted=True,
                )
                for symbol in ("AAPL", "MSFT")
            ]
        )
        await session.commit()

    await poller.poll()  # both quoted at 20.5, half of or ten times Friday's close

    async with session_factory() as session:
        assert set(await PaperSplitRepository(session).holds()) == {"AAPL"}


