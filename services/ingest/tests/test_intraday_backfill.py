"""The backfill against a real database, the real exchange calendar and the real Schwab adapter
over a fake schwab-py client serving synthetic five-minute bars: the readings stored per mark,
half days, previous closes and splits, empty and failed stocks, a stopped run and a rerun."""

import asyncio
import re
from datetime import UTC, date, datetime, timedelta
from pathlib import Path

import pytest
from authlib.integrations.base_client import OAuthError
from sqlalchemy import func, select, text

from rs_analysis.intraday import VOLUME_CURVE, session_elapsed, volume_today
from rs_domain import (
    EASTERN,
    BackfillStatus,
    IntradayReading,
    ReadingOrigin,
    StoredDailyBar,
    UniverseCounts,
    UniverseListing,
    UniverseSnapshot,
    eastern_day,
)
from rs_ingest.tools import intraday_backfill as tool
from rs_ingest.tools.intraday_backfill import (
    BackfillReport,
    BackfillStopped,
    VolumeSum,
    backfill_intraday,
    session_readings,
)
from rs_persistence import (
    AlertRow,
    CandidateRow,
    DailyBarRepository,
    IntradayPollRow,
    IntradayReadingRow,
    IntradayRepository,
    UniverseRepository,
)
from rs_sources import ExchangeCalendar
from rs_sources.schwab import FiveMinuteBar, SchwabAuthError, SchwabMarketData

CALENDAR = ExchangeCalendar()
OPERATIONS = Path(__file__).resolve().parents[3] / "docs" / "operations.md"

WEDNESDAY = date(2026, 11, 25)
HALF_DAY = date(2026, 11, 27)  # closes 13:00 ET; Thanksgiving is between the two
MONDAY = date(2026, 11, 30)
# The evening of the Monday: it is the last settled session.
NOW = datetime(2026, 11, 30, 23, 0, tzinfo=UTC)


def eastern(day: date, hour: int, minute: int) -> datetime:
    return datetime(day.year, day.month, day.day, hour, minute, tzinfo=EASTERN).astimezone(UTC)


class FakeClock:
    def __init__(self, now: datetime = NOW) -> None:
        self.current = now

    def now(self) -> datetime:
        return self.current


class Limiter:
    def __init__(self) -> None:
        self.calls = 0

    async def acquire(self) -> None:
        self.calls += 1


class FakeResponse:
    def __init__(self, payload, status_code=200):
        self.status_code = status_code
        self._payload = payload

    def json(self):
        return self._payload


def candle(day: date, hour: int, minute: int, close: float = 20.0, volume: int = 100) -> dict:
    begins = eastern(day, hour, minute)
    return {
        "datetime": int(begins.timestamp() * 1000),
        "open": close,
        "high": close,
        "low": close,
        "close": close,
        "volume": volume,
    }


def session(day: date, close: float = 20.0, volume: int = 100) -> list[dict]:
    """A pre-market candle, then one every five minutes of the regular session."""
    out = [candle(day, 8, 0, close, volume)]
    moment = CALENDAR.session_open(day)
    while moment < CALENDAR.session_close(day):
        local = moment.astimezone(EASTERN)
        out.append(candle(day, local.hour, local.minute, close, volume))
        moment += timedelta(minutes=5)
    return out


class FakeSchwab:
    """schwab-py's five-minute history: each symbol's candles inside the window asked, the
    latest `cap` of them when a call does not answer whole. `failing` scripts a symbol."""

    def __init__(self, candles: dict[str, list[dict]], cap: int | None = None) -> None:
        self.candles = candles
        self.cap = cap
        self.failing: dict[str, int | Exception] = {}
        self.calls: list[tuple[str, date, date]] = []

    def asked(self, symbol: str) -> int:
        return sum(call[0] == symbol for call in self.calls)

    async def get_price_history_every_five_minutes(
        self, symbol, *, start_datetime, end_datetime, need_extended_hours_data
    ):
        assert need_extended_hours_data is True
        self.calls.append((symbol, start_datetime.date(), end_datetime.date()))
        failure = self.failing.get(symbol)
        if isinstance(failure, Exception):
            raise failure
        if failure is not None:
            return FakeResponse({}, status_code=failure)
        held = [
            c
            for c in self.candles.get(symbol, [])
            if start_datetime.timestamp() <= c["datetime"] / 1000 <= end_datetime.timestamp()
        ]
        return FakeResponse({"candles": held[-self.cap :] if self.cap else held})


def market(candles: dict[str, list[dict]] | None = None, **kwargs) -> FakeSchwab:
    sessions = session(WEDNESDAY) + session(HALF_DAY) + session(MONDAY)
    return FakeSchwab({"SPY": sessions, **(candles if candles is not None else {"AAA": sessions})}, **kwargs)


@pytest.fixture
def seed(session_factory):
    async def seed(
        *symbols: str, closes: dict[str, dict[date, float]] | None = None, volume: int = 1000
    ) -> None:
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
        async with session_factory() as s:
            await UniverseRepository(s).save(
                UniverseSnapshot(
                    snapshot_date=MONDAY,
                    as_of=eastern(MONDAY, 18, 1),
                    counts=UniverseCounts(nasdaq_listed=1, other_listed=1, options_symbols=1, cboe_symbols=1),
                    optionable_carried=False,
                    listings=listings,
                )
            )
            await DailyBarRepository(s).insert_many(
                [
                    StoredDailyBar(
                        symbol=symbol,
                        session_date=day,
                        open=close,
                        high=close,
                        low=close,
                        close=close,
                        volume=volume,
                        fetched_at=NOW,
                        adjusted=True,
                    )
                    for symbol, days in (closes or {}).items()
                    for day, close in days.items()
                ]
            )
            await s.commit()

    return seed


@pytest.fixture
def run(session_factory):
    async def run(schwab: FakeSchwab, *, now: datetime = NOW, report: BackfillReport | None = None):
        return await backfill_intraday(
            session_factory=session_factory,
            source=SchwabMarketData(schwab, CALENDAR),
            limiter=Limiter(),
            calendar=CALENDAR,
            clock=FakeClock(now),
            report=report,
        )

    return run


async def readings(session_factory, symbol: str, day: date | None = None) -> list[IntradayReadingRow]:
    async with session_factory() as s:
        rows = await s.scalars(
            select(IntradayReadingRow)
            .where(IntradayReadingRow.symbol == symbol)
            .order_by(IntradayReadingRow.polled_at)
        )
        return [row for row in rows if day is None or eastern_day(row.polled_at) == day]


async def records(session_factory) -> dict:
    async with session_factory() as s:
        return await IntradayRepository(s).backfills()


async def count(session_factory, table) -> int:
    async with session_factory() as s:
        return await s.scalar(select(func.count()).select_from(table))


async def test_each_mark_gets_the_last_price_and_the_volume_so_far(session_factory, seed, run):
    bars = [
        candle(MONDAY, 8, 0, 19.0, 50),
        candle(MONDAY, 9, 30, 20.0, 100),
        candle(MONDAY, 9, 40, 21.0, 200),
        candle(MONDAY, 9, 45, 22.0, 400),  # ends 9:50, after the 9:45 mark
        candle(MONDAY, 16, 0, 30.0, 800),  # starts at the close: the closing auction
        candle(MONDAY, 16, 5, 31.0, 1600),  # after hours
    ]
    await seed("AAA", closes={"AAA": {HALF_DAY: 18.0}})

    report = await run(market({"AAA": bars}))

    stored = await readings(session_factory, "AAA")
    assert len(stored) == 26
    first, second, last = stored[0], stored[1], stored[-1]
    assert (first.polled_at, first.price, first.volume) == (eastern(MONDAY, 9, 45), 21.0, 350)
    assert first.quote_time == eastern(MONDAY, 9, 45)
    assert (second.polled_at, second.price, second.volume) == (eastern(MONDAY, 10, 0), 22.0, 750)
    # The closing auction counts at the close, and the price stays the session's last.
    assert (last.polled_at, last.price, last.volume) == (eastern(MONDAY, 16, 0), 22.0, 1550)
    assert stored[-2].volume == 750
    assert {(row.previous_close, row.origin, row.suspected_split) for row in stored} == {(18.0, "backfilled", False)}
    assert (report.stocks, report.filled, report.empty, report.failed, report.left) == (2, 2, 0, 0, 0)


def test_how_volume_is_summed_is_one_choice():
    bars = [
        FiveMinuteBar(eastern(MONDAY, 8, 0), 19.0, 50),
        FiveMinuteBar(eastern(MONDAY, 9, 30), 20.0, 100),
    ]

    def first_volume(**kwargs):
        return session_readings(CALENDAR, "AAA", MONDAY, bars, 18.0, suspected_split=False, **kwargs)[0].volume

    assert tool.BACKFILL_VOLUME_SUM is VolumeSum.EXTENDED
    assert first_volume() == 150
    assert first_volume(volume_sum=VolumeSum.REGULAR) == 100


async def test_a_half_day_has_marks_to_its_early_close_and_the_previous_close_skips_the_holiday(
    session_factory, seed, run
):
    await seed("AAA", closes={"AAA": {WEDNESDAY: 19.5, HALF_DAY: 20.0}})

    await run(market())

    half = await readings(session_factory, "AAA", HALF_DAY)
    assert [half[0].polled_at, half[-1].polled_at] == [eastern(HALF_DAY, 9, 45), eastern(HALF_DAY, 13, 0)]
    assert len(half) == 14
    assert half[0].previous_close == 19.5
    assert {row.previous_close for row in await readings(session_factory, "AAA", MONDAY)} == {20.0}
    # No daily bar of the session before the first one: no previous close.
    assert {row.previous_close for row in await readings(session_factory, "AAA", WEDNESDAY)} == {None}


async def test_no_trade_yet_is_zero_volume_and_a_session_without_bars_is_unobserved(session_factory, seed, run):
    bars = [candle(MONDAY, 11, 0, 21.0, 300)]  # no candle at all on the two sessions before
    await seed("AAA", "BBB", closes={"AAA": {HALF_DAY: 20.0}})

    await run(market({"AAA": bars, "BBB": bars}))

    stored = await readings(session_factory, "AAA")
    assert {eastern_day(row.polled_at) for row in stored} == {MONDAY}
    first = stored[0]
    assert (first.price, first.volume) == (20.0, 0)
    assert first.quote_time == eastern(HALF_DAY, 13, 0)  # true since the close before
    assert [row.volume for row in stored if row.polled_at == eastern(MONDAY, 11, 15)] == [300]
    # With no previous close there is no price before the first trade, so those marks are absent.
    assert (await readings(session_factory, "BBB"))[0].polled_at == eastern(MONDAY, 11, 15)


async def test_a_session_with_a_broken_candle_is_left_unobserved(session_factory, seed, run):
    bars = session(HALF_DAY) + session(MONDAY)
    bars[-1] = bars[-1] | {"volume": None}
    await seed("AAA")

    await run(market({"AAA": bars}))

    assert {eastern_day(row.polled_at) for row in await readings(session_factory, "AAA")} == {HALF_DAY}


async def test_bars_on_another_split_basis_move_the_previous_close_and_are_labelled(session_factory, seed, run):
    # A 2-for-1 split on Monday, the five-minute bars not adjusted for it and the daily bars adjusted.
    bars = session(WEDNESDAY, 40.0) + session(HALF_DAY, 40.0) + session(MONDAY, 20.0)
    tuesday = date(2026, 11, 24)
    await seed("AAA", closes={"AAA": {tuesday: 20.0, WEDNESDAY: 20.0, HALF_DAY: 20.0, MONDAY: 20.0}})

    report = await run(market({"AAA": bars}))

    # The first session has no bars before it: its own daily bar tells the basis.
    first = await readings(session_factory, "AAA", WEDNESDAY)
    before = await readings(session_factory, "AAA", HALF_DAY)
    split_day = await readings(session_factory, "AAA", MONDAY)
    assert {(row.price, row.previous_close, row.suspected_split) for row in before} == {(40.0, 40.0, True)}
    assert {(row.price, row.previous_close, row.suspected_split) for row in first} == {(40.0, 40.0, True)}
    # The split day's bars are on the daily bars' basis again, and so is its previous close.
    assert {(row.price, row.previous_close, row.suspected_split) for row in split_day} == {(20.0, 20.0, True)}
    assert report.suspected_splits == 3


async def test_a_price_a_split_ratio_from_the_previous_close_is_labelled(session_factory, seed, run):
    await seed("AAA", closes={"AAA": {HALF_DAY: 40.0, MONDAY: 20.0}})

    await run(market({"AAA": session(MONDAY, 20.0)}))

    stored = await readings(session_factory, "AAA")
    assert {(row.previous_close, row.suspected_split) for row in stored} == {(40.0, True)}


@pytest.mark.parametrize("daily_close", [2.5, 500.0])
async def test_bars_on_another_basis_at_a_ratio_not_searched_for_are_labelled(session_factory, seed, run, daily_close):
    # An 8-for-1 or a 1-for-25 since: the daily bars adjusted, the five-minute bars not.
    await seed("AAA", closes={"AAA": {HALF_DAY: daily_close, MONDAY: daily_close}})

    report = await run(market({"AAA": session(HALF_DAY, 20.0) + session(MONDAY, 20.0)}))

    assert {row.suspected_split for row in await readings(session_factory, "AAA")} == {True}
    assert report.suspected_splits == 2


async def test_a_daily_close_a_little_off_the_bars_is_not_a_split(session_factory, seed, run):
    await seed("AAA", closes={"AAA": {HALF_DAY: 22.0, MONDAY: 22.0}})

    report = await run(market({"AAA": session(HALF_DAY, 20.0) + session(MONDAY, 20.0)}))

    assert report.suspected_splits == 0


async def test_each_session_is_scaled_to_its_own_daily_bar_and_the_close_holds_all_of_it(session_factory, seed, run):
    await seed("AAA", closes={"AAA": {HALF_DAY: 20.0, MONDAY: 20.0}}, volume=10_000)
    bars = [*session(HALF_DAY), candle(HALF_DAY, 13, 0), *session(MONDAY), candle(MONDAY, 16, 0, volume=2_100)]

    await run(market({"AAA": bars}))

    half, full = [await readings(session_factory, "AAA", day) for day in (HALF_DAY, MONDAY)]
    # The volume stays the bars': pre-market, the regular candles by then and the one at the close.
    assert (len(half), half[0].volume, half[-1].volume) == (14, 400, 4_400)
    assert (len(full), full[0].volume, full[-1].volume) == (26, 400, 10_000)
    assert {row.volume_scale for row in half} == {10_000 / 4_400}
    assert {row.volume_scale for row in full} == {1.0}
    async with session_factory() as s:
        stored = await IntradayRepository(s).readings_of("AAA", eastern(HALF_DAY, 0, 0), eastern(MONDAY, 23, 0))
    at_close = {eastern(HALF_DAY, 13, 0), eastern(MONDAY, 16, 0)}
    assert [r.judged_volume for r in stored if r.polled_at in at_close] == [10_000, 10_000]


async def test_a_normal_days_scaled_history_and_a_live_reading_of_the_same_volume_get_the_same_multiple(
    session_factory, seed, run
):
    # The bars of a session hold 7,900 of the 10,000 shares its daily bar counts.
    daily_volume = 10_000
    await seed("AAA", closes={"AAA": {HALF_DAY: 20.0, MONDAY: 20.0}}, volume=daily_volume)

    await run(market({"AAA": session(MONDAY)}))

    async with session_factory() as s:
        stored = await IntradayRepository(s).readings_of("AAA", eastern(MONDAY, 0, 0), eastern(MONDAY, 23, 0))
    history = [
        StoredDailyBar(
            symbol="AAA",
            session_date=day,
            open=20.0,
            high=20.0,
            low=20.0,
            close=20.0,
            volume=daily_volume,
            fetched_at=NOW,
            adjusted=True,
        )
        for day in CALENDAR.sessions_in_range(date(2026, 10, 1), HALF_DAY)
    ]

    def multiple(reading: IntradayReading) -> float:
        elapsed = session_elapsed(
            reading.polled_at, CALENDAR.session_open(MONDAY), CALENDAR.session_close(MONDAY)
        )
        traded = volume_today(
            reading, history, history, day=MONDAY, previous_session=HALF_DAY, elapsed=elapsed, curve=VOLUME_CURVE
        )
        return traded.volume / traded.normal

    for backfilled_reading in (stored[12], stored[-1]):
        same_volume = backfilled_reading.judged_volume
        live = backfilled_reading.model_copy(
            update={"origin": ReadingOrigin.LIVE, "volume_scale": None, "volume": same_volume}
        )
        assert multiple(backfilled_reading) == multiple(live)
    # At the close both are the whole day, so a normal day reads as once the normal.
    assert stored[-1].judged_volume == daily_volume
    assert multiple(stored[-1]) == pytest.approx(1.0)


@pytest.mark.parametrize(
    ("closes", "volume"),
    [
        ({}, 10_000),  # no daily bar of the day
        ({MONDAY: 20.0}, 0),  # a daily bar that says nothing traded
        ({MONDAY: 40.0}, 10_000),  # a suspected split
    ],
)
async def test_a_session_that_cannot_be_scaled_has_no_factor(session_factory, seed, run, closes, volume):
    await seed("AAA", closes={"AAA": closes}, volume=volume)

    await run(market({"AAA": session(MONDAY, 20.0)}))

    stored = await readings(session_factory, "AAA")
    assert stored and {row.volume_scale for row in stored} == {None}


async def recompute_factors(session_factory) -> None:
    """Run the operations doc's statement that recomputes the factor from stored rows."""
    command = re.search(r'psql -c "(SET [^"]*UPDATE intraday_reading[^"]*)"', OPERATIONS.read_text(encoding="utf-8"))
    assert command
    async with session_factory() as s:
        for statement in command[1].split(";"):
            await s.execute(text(statement))
        await s.commit()


async def test_the_documented_statement_recomputes_the_factors_the_backfill_gives(session_factory, seed, run):
    days = (WEDNESDAY, HALF_DAY, MONDAY)
    stocks = ("AAA", "LATE", "OTHER", "NOCLOSE", "SPLIT", "SPY")
    closes = {symbol: dict.fromkeys(days, 20.0) for symbol in stocks}
    del closes["LATE"][MONDAY], closes["OTHER"][MONDAY]
    closes["SPLIT"][MONDAY] = 40.0
    await seed(*stocks[:-1], closes=closes, volume=10_000)
    bars = [bar for day in days for bar in session(day)]
    live = IntradayReading(
        polled_at=eastern(MONDAY, 10, 0),
        symbol="AAA",
        price=20.0,
        previous_close=20.0,
        volume=777,
        quote_time=eastern(MONDAY, 10, 0),
        origin=ReadingOrigin.LIVE,
    )
    async with session_factory() as s:
        await IntradayRepository(s).insert_readings([live])
        await s.commit()
    await run(market({symbol: bars for symbol in stocks}))

    async def stored() -> dict:
        return {
            (symbol, row.polled_at): (row.volume, row.volume_scale)
            for symbol in stocks
            for row in await readings(session_factory, symbol)
        }

    def without_close(symbol: str, at: datetime) -> bool:
        day = eastern_day(at)
        return day == WEDNESDAY or (symbol, day) == ("NOCLOSE", MONDAY)

    filled = await stored()
    async with session_factory() as s:
        # Every Wednesday close is gone, and one stock's of the Monday.
        await s.execute(
            text("DELETE FROM intraday_reading WHERE polled_at = :a OR (polled_at = :b AND symbol = 'NOCLOSE')"),
            {"a": eastern(WEDNESDAY, 16, 0), "b": eastern(MONDAY, 16, 0)},
        )
        await s.execute(
            text(
                "UPDATE intraday_reading SET volume_scale = CASE WHEN polled_at >= :half THEN 99 END "
                "WHERE origin = 'backfilled' AND NOT suspected_split "
                "AND NOT (symbol = 'NOCLOSE' AND polled_at >= :monday)"
            ),
            {"half": eastern(HALF_DAY, 0, 0), "monday": eastern(MONDAY, 0, 0)},
        )
        await s.execute(
            text("UPDATE intraday_reading SET volume_scale = NULL WHERE symbol = 'NOCLOSE' AND polled_at >= :monday"),
            {"monday": eastern(MONDAY, 0, 0)},
        )
        await s.execute(text("SELECT compress_chunk(c, if_not_compressed => true) FROM show_chunks('intraday_reading') c"))
        await s.commit()

    await recompute_factors(session_factory)

    expected = {
        key: (volume, None if without_close(*key) else scale)
        for key, (volume, scale) in filled.items()
        if key[1] != eastern(WEDNESDAY, 16, 0) and key != ("NOCLOSE", eastern(MONDAY, 16, 0))
    }
    assert await stored() == expected
    assert expected["AAA", eastern(HALF_DAY, 10, 0)][1] == 10_000 / 4_300
    assert expected["AAA", eastern(MONDAY, 10, 0)] == (777, None)
    assert expected["AAA", eastern(MONDAY, 11, 0)][1] is not None
    assert {expected[symbol, eastern(MONDAY, 11, 0)][1] for symbol in ("LATE", "OTHER", "SPLIT")} == {None}

    # The daily bars arrive: one on the bars' basis, one not.
    async with session_factory() as s:
        await DailyBarRepository(s).insert_many(
            [
                StoredDailyBar(
                    symbol=symbol,
                    session_date=MONDAY,
                    open=close,
                    high=close,
                    low=close,
                    close=close,
                    volume=10_000,
                    fetched_at=NOW,
                    adjusted=True,
                )
                for symbol, close in (("LATE", 20.0), ("OTHER", 40.0))
            ]
        )
        await s.commit()
    await recompute_factors(session_factory)

    late = await readings(session_factory, "LATE", MONDAY)
    assert {row.volume_scale for row in late} == {filled["AAA", eastern(HALF_DAY, 10, 0)][1] * 4_300 / late[-1].volume}
    assert {row.volume_scale for row in await readings(session_factory, "OTHER", MONDAY)} == {None}


async def test_an_empty_stock_is_not_asked_again_for_a_week(session_factory, seed, run):
    await seed("AAA", "GONE", "ODD")
    schwab = market()
    schwab.failing["ODD"] = 400  # Schwab's answer about the symbol, not a failure

    report = await run(schwab)

    assert (report.filled, report.empty, report.failed) == (2, 2, 0)
    assert {s: r.status for s, r in (await records(session_factory)).items()} == {
        "SPY": BackfillStatus.FILLED,
        "AAA": BackfillStatus.FILLED,
        "GONE": BackfillStatus.EMPTY,
        "ODD": BackfillStatus.EMPTY,
    }

    again = market()
    report = await run(again)

    assert [call[0] for call in again.calls] == ["SPY"] * len(again.calls)  # SPY alone is asked
    assert (report.filled, report.empty, report.skipped, report.readings) == (2, 2, 3, 0)

    later = market()
    await run(later, now=NOW + timedelta(days=8))

    assert later.asked("GONE") == 1 and later.asked("ODD") == 1


async def test_a_rerun_fills_only_gaps_and_never_overwrites_a_live_reading(session_factory, seed, run):
    await seed("AAA")
    live = IntradayReading(
        polled_at=eastern(MONDAY, 10, 0),
        symbol="AAA",
        price=99.0,
        volume=7,
        quote_time=eastern(MONDAY, 10, 0),
        origin=ReadingOrigin.LIVE,
    )
    async with session_factory() as s:
        await IntradayRepository(s).insert_readings([live])
        await s.commit()

    first = await run(market({"AAA": session(MONDAY)}))

    assert first.readings == (26 + 14 + 26) + 25  # SPY's three sessions, and AAA's but the live mark
    stored = await readings(session_factory, "AAA")
    assert [(row.price, row.origin) for row in stored if row.polled_at == live.polled_at] == [(99.0, "live")]

    # The next session, with a chunk already compressed as the policy would leave it.
    async with session_factory() as s:
        await s.execute(text("SELECT compress_chunk(c, if_not_compressed => true) FROM show_chunks('intraday_reading') c"))
        await s.commit()
    tuesday = date(2026, 12, 1)
    second = await run(
        market({"AAA": session(MONDAY, 50.0) + session(tuesday)}), now=NOW + timedelta(days=1)
    )

    assert second.readings == 26  # only the new session's
    assert [row.price for row in await readings(session_factory, "AAA", MONDAY)].count(20.0) == 25
    assert len(await readings(session_factory, "AAA")) == 52


async def test_earlier_windows_are_asked_while_one_call_does_not_hold_the_history(session_factory, seed, run):
    await seed("AAA", "NEW")
    whole = session(WEDNESDAY) + session(HALF_DAY) + session(MONDAY)
    capped = market({"AAA": whole, "NEW": session(MONDAY)}, cap=100)

    report = await run(capped)

    assert {eastern_day(row.polled_at) for row in await readings(session_factory, "AAA")} == {
        WEDNESDAY,
        HALF_DAY,
        MONDAY,
    }
    wednesday = await readings(session_factory, "AAA", WEDNESDAY)
    assert wednesday[-1].volume == 79 * 100  # the pages that cut the day are summed whole, once
    assert capped.asked("AAA") > 2
    assert report.filled == 3


async def test_a_history_reaching_spys_start_is_taken_in_one_call(seed, run):
    await seed("AAA", "NEW")
    long = [candle(date(2026, 9, 1), 10, 0)] + session(MONDAY)
    schwab = FakeSchwab({"SPY": long, "AAA": long, "NEW": session(MONDAY)})

    await run(schwab)

    assert schwab.asked("AAA") == 1
    assert schwab.asked("NEW") == 2  # younger than SPY's history: asked once for anything older


async def test_a_dead_token_stops_the_run_and_a_rerun_resumes(session_factory, seed, run, monkeypatch):
    monkeypatch.setattr(tool, "CONCURRENCY", 1)
    await seed("AAA", "BBB", "CCC")
    bars = session(MONDAY)
    schwab = market({"AAA": bars, "BBB": bars, "CCC": bars})
    schwab.failing["BBB"] = OAuthError(error="invalid_grant")
    report = BackfillReport()

    with pytest.raises(SchwabAuthError):
        await run(schwab, report=report)

    assert (report.filled, report.failed, report.left) == (2, 0, 2)
    assert set(await records(session_factory)) == {"SPY", "AAA"}
    assert await readings(session_factory, "BBB") == []

    healed = market({"AAA": bars, "BBB": bars, "CCC": bars})
    report = await run(healed)

    assert (report.filled, report.skipped, report.left) == (4, 1, 0)
    assert healed.asked("AAA") == 0


async def test_a_failed_stock_is_tried_twice_counted_and_asked_next_run(session_factory, seed, run):
    await seed("AAA", "BBB")
    schwab = market({"AAA": session(MONDAY), "BBB": session(MONDAY)})
    schwab.failing["BBB"] = 502

    report = await run(schwab)

    assert (report.filled, report.empty, report.failed) == (2, 0, 1)
    assert schwab.asked("BBB") == 2
    assert "BBB" not in await records(session_factory)


@pytest.mark.parametrize("failure", [429, 502])
async def test_a_rate_limit_or_a_row_of_failures_stops_the_run(seed, run, monkeypatch, failure):
    monkeypatch.setattr(tool, "CONCURRENCY", 1)
    names = [f"S{n:02d}" for n in range(tool.MAX_CONSECUTIVE_FAILURES + 5)]
    await seed(*names)
    schwab = market({})
    schwab.failing.update(dict.fromkeys(names, failure))
    report = BackfillReport()

    with pytest.raises(Exception) as stopped:
        await run(schwab, report=report)

    if failure == 502:
        assert isinstance(stopped.value, BackfillStopped)
        assert report.failed == tool.MAX_CONSECUTIVE_FAILURES
    else:
        assert report.failed == 0
        assert len(schwab.calls) == 2 + 1  # SPY's two, then the one refused
    assert report.left > 0


async def test_no_history_of_spy_stops_the_run(session_factory, seed, run):
    await seed("AAA")

    with pytest.raises(BackfillStopped, match="SPY"):
        await run(FakeSchwab({}))

    assert await records(session_factory) == {}


async def test_the_command_fills_the_readings_and_makes_no_hit_or_alert(
    migrated_db_url, session_factory, seed, monkeypatch, capsys
):
    bars = session(MONDAY)
    schwab = market({"AAA": bars})

    async def client(*args, **kwargs):
        schwab.set_timeout = lambda timeout: None
        return schwab

    class Clock(FakeClock):
        def __init__(self) -> None:
            super().__init__(NOW)

    monkeypatch.setenv("RS_DB_URL", migrated_db_url)
    monkeypatch.setenv("SCHWAB_API_KEY", "key")
    monkeypatch.setenv("SCHWAB_API_SECRET", "secret")
    monkeypatch.setenv("RS_EDGAR_USER_AGENT", "test@example.com")
    monkeypatch.setenv("RS_INGEST_SCHWAB_CALLS_PER_MINUTE", "6000")
    monkeypatch.setattr(tool, "build_schwab_client", client)
    monkeypatch.setattr(tool, "SystemClock", Clock)
    monkeypatch.setattr(tool, "configure_logging", lambda service: None)

    await seed("AAA")

    assert await asyncio.to_thread(tool.main, []) == 0  # the command runs its own event loop

    assert "2 stocks: 2 filled, 0 empty, 0 failed, 0 left" in capsys.readouterr().out
    assert len(await readings(session_factory, "AAA")) == 26
    for table in (CandidateRow, AlertRow, IntradayPollRow):
        assert await count(session_factory, table) == 0
