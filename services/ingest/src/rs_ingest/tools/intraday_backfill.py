"""Fill past intraday readings from Schwab's five-minute bars.

    python -m rs_ingest.tools.intraday_backfill

Every stock of the latest Universe and SPY gets one reading per 15-minute mark of each session
Schwab still holds bars of, up to the last settled session, stored like a live reading with
origin `backfilled`. A reading already stored, live or backfilled, is never changed, so a rerun
fills only gaps. Each stock's readings and its record are committed together, so a run can be
stopped at any time and started again: a stock filled through the last settled session is not
asked again, one with no history not for a week, and one that failed every run. SPY goes first,
and says how far back Schwab's history reaches.

A session is filled only when Schwab answered with a candle of it. A mark before the session's
first trade carries zero volume at the previous close; a session without a candle is left
unobserved. The previous close is the stored daily bar's of the session before, moved to the
split basis of the session's five-minute bars when those and the daily bars disagree by a split
ratio, and empty when no daily bar is stored, so fill the daily bars first.

A reading's volume is the five-minute bars' as they are. Those hold less than the daily bar, so
each session's readings also carry `volume_scale`, its daily bar volume over its five-minute
total, which they are judged by. The total, and the reading at the close, count the bar that
starts at the close: it holds the closing auction, as a live quote there does. A session with
no daily bar, no volume or a suspected split has no factor and is not judged.

A session where the
two disagree by a split ratio or by more than 20% either way, or whose price jumps from the
previous close by a split ratio, has its readings labelled `suspected_split`.

The run writes readings and its own records only: no hit and no Alert comes of it. It runs beside
ingest and calls Schwab only in slots of the shared budget ingest leaves free, standing back while
ingest is calling, so the nightly passes come first. It reads the stored Schwab token and never
writes it. It reads ingest's settings like the daemon (the environment, or `.env` in the working
directory). Exit 0 when every stock is filled or empty, 1 when some failed or the run stopped
early, 2 on bad configuration.
"""

import argparse
import asyncio
import logging
import sys
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from datetime import date, datetime, timedelta
from enum import StrEnum
from functools import cache
from typing import Protocol

import httpx
from pydantic import ValidationError
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from rs_analysis.intraday import further_apart
from rs_analysis.outcomes import split_factor
from rs_domain import (
    BENCHMARK,
    SESSION_SEARCH,
    BackfillStatus,
    Clock,
    IntradayBackfill,
    IntradayReading,
    ReadingOrigin,
    StoredDailyBar,
    SystemClock,
    TradingCalendar,
    eastern_day,
    previous_session,
)
from rs_ingest.chains import ATTEMPTS
from rs_ingest.intraday_poll import session_marks
from rs_ingest.rate_limit import BackgroundLimiter
from rs_ingest.sessions import last_settled_session
from rs_ingest.settings import LOGIN_HINT, IngestSettings
from rs_ingest.tools.sweep_probe.tokens import ReadOnlyTokenStore
from rs_observability import configure_logging
from rs_persistence import (
    DailyBarRepository,
    IntradayRepository,
    SchwabBudget,
    SchwabTokenStore,
    UniverseRepository,
    build_engine,
    build_session_factory,
)
from rs_sources import ExchangeCalendar
from rs_sources.schwab import (
    TOKEN_ERRORS,
    FiveMinuteBar,
    FiveMinuteHistory,
    SchwabFailure,
    SchwabMarketData,
    build_schwab_client,
    schwab_failure,
    schwab_symbol,
)

logger = logging.getLogger(__name__)


class VolumeSum(StrEnum):
    """Which of a day's five-minute bars make up its volume so far."""

    REGULAR = "regular"  # from the open
    EXTENDED = "extended"  # pre-market included


# How a backfilled reading sums volume. Pre-market counts. The volume curves and the scale
# factor are measured on this sum, so another needs new curves.
BACKFILL_VOLUME_SUM = VolumeSum.EXTENDED

BAR = timedelta(minutes=5)
# How far a session's last five-minute price may be from its daily close before the two are
# taken to be on different bases, whatever the ratio. How closely they agree has not been
# measured, so this leaves room for a closing auction: less than the 25% of a 5-for-4 split.
SAME_BASIS_WITHIN = 0.2
# How far back the history is asked for: more than five-minute history is known to reach.
HISTORY = timedelta(days=400)
# A stock with no history is asked again this long after, or under a new spelling.
EMPTY_RETRY = timedelta(days=7)
# Stocks in flight at once; the budget spaces the calls, this covers how long one takes to answer.
CONCURRENCY = 8
# Schwab or the database is down; stop instead of failing the whole Universe.
MAX_CONSECUTIVE_FAILURES = 10
PROGRESS_EVERY = 200
REQUEST_TIMEOUT_SECONDS = 60.0


class FiveMinuteSource(Protocol):
    async def five_minute_history(self, symbol: str, start: date, end: date) -> FiveMinuteHistory: ...


class Limiter(Protocol):
    async def acquire(self) -> None: ...


class BackfillStopped(RuntimeError):
    """The run cannot go on; the message says why."""


class _CachedCalendar:
    """A calendar that works each answer out once: every stock asks about the same days."""

    def __init__(self, calendar: TradingCalendar) -> None:
        self.is_session = cache(calendar.is_session)
        self.session_open = cache(calendar.session_open)
        self.session_close = cache(calendar.session_close)
        self.sessions_in_range = cache(calendar.sessions_in_range)


@dataclass
class BackfillReport:
    stocks: int = 0
    # Stocks that ended filled or empty, the ones an earlier run settled included.
    filled: int = 0
    empty: int = 0
    failed: int = 0
    # Of filled and empty, those this run did not ask about again.
    skipped: int = 0
    readings: int = 0
    # Sessions of stocks, among those fetched, whose readings carry a suspected split (a
    # reading already stored keeps the label it has).
    suspected_splits: int = 0

    @property
    def left(self) -> int:
        return self.stocks - self.filled - self.empty - self.failed

    def count(self, status: BackfillStatus) -> None:
        if status is BackfillStatus.FILLED:
            self.filled += 1
        else:
            self.empty += 1

    def __str__(self) -> str:
        return (
            f"{self.stocks} stocks: {self.filled} filled, {self.empty} empty, {self.failed} failed, "
            f"{self.left} left ({self.skipped} settled by an earlier run); {self.readings} readings stored, "
            f"suspected split seen in {self.suspected_splits} fetched stock sessions"
        )


def volumes_by_mark(bars: Sequence[FiveMinuteBar], marks: Sequence[datetime], closes: datetime) -> list[int]:
    """The volume of one day's `bars` (in time order) traded by each of `marks` (in order).
    The mark at the close also counts the bar that starts there: it holds the closing auction."""
    volumes = []
    taken = volume = 0
    for mark in marks:
        while taken < len(bars) and (
            bars[taken].start + BAR <= mark or (mark >= closes and bars[taken].start <= closes)
        ):
            volume += bars[taken].volume
            taken += 1
        volumes.append(volume)
    return volumes


def session_readings(
    calendar: TradingCalendar,
    symbol: str,
    day: date,
    bars: Sequence[FiveMinuteBar],
    previous_close: float | None,
    *,
    suspected_split: bool,
    daily_volume: int | None = None,
    volume_sum: VolumeSum = BACKFILL_VOLUME_SUM,
) -> list[IntradayReading]:
    """One reading per mark of `day` from its five-minute `bars` (in time order, at least one):
    the last close and the volume summed up to the mark. A mark before the day's first trade has
    zero volume at `previous_close`, true since that session's close, and none without it.
    `daily_volume` is the day's daily bar's, which the readings' factor is measured from; there
    is no factor without it or on a suspected split."""
    opens, closes = calendar.session_open(day), calendar.session_close(day)
    marks = session_marks(calendar, day)
    counted = [bar for bar in bars if volume_sum is VolumeSum.EXTENDED or bar.start >= opens]
    volumes = volumes_by_mark(counted, marks, closes)
    # The last mark is the close, so its volume is the day's total.
    total = volumes[-1]
    scale = None if suspected_split or not daily_volume or not total else daily_volume / total
    readings = []
    taken = 0
    for mark, volume in zip(marks, volumes, strict=True):
        while taken < len(bars) and bars[taken].start + BAR <= mark:
            taken += 1
        if taken:
            price, quote_time = bars[taken - 1].close, bars[taken - 1].start + BAR
        elif previous_close is not None:
            price, quote_time = previous_close, calendar.session_close(previous_session(calendar, day))
        else:
            continue
        readings.append(
            IntradayReading(
                polled_at=mark,
                symbol=symbol,
                price=price,
                previous_close=previous_close,
                volume=volume,
                quote_time=quote_time,
                origin=ReadingOrigin.BACKFILLED,
                suspected_split=suspected_split,
                volume_scale=scale,
            )
        )
    return readings


def stock_readings(
    calendar: TradingCalendar,
    symbol: str,
    history: FiveMinuteHistory,
    daily: Mapping[date, StoredDailyBar],
) -> tuple[list[IntradayReading], int]:
    """The readings of every session `history` has a candle of, and how many of those sessions
    are labelled a suspected split."""
    days: dict[date, list[FiveMinuteBar]] = {}
    for bar in history.bars:
        days.setdefault(eastern_day(bar.start), []).append(bar)
    readings: list[IntradayReading] = []
    splits = 0
    for day, bars in days.items():
        if day in history.broken_days or not calendar.is_session(day):
            continue
        previous_day = previous_session(calendar, day)
        previous_bar, day_bar = daily.get(previous_day), daily.get(day)
        previous_close = None if previous_bar is None else previous_bar.close
        previous_last = _last_regular_close(calendar, previous_day, days.get(previous_day, []))
        last = _last_regular_close(calendar, day, bars)
        # The stored daily close and the bars' own last price of one session differ widely
        # only when they are on different bases.
        day_close = None if day_bar is None else day_bar.close
        day_factor = None if day_close is None or last is None else split_factor(day_close, last)
        previous_factor = (
            None if previous_close is None or previous_last is None else split_factor(previous_close, previous_last)
        )
        suspected = _other_basis(day_close, last) or _other_basis(previous_close, previous_last)
        # The previous close follows the basis of this session's bars, told by its own daily
        # bar, or by the previous session's when this one cannot be compared.
        factor = previous_factor if day_close is None or last is None else day_factor
        if previous_close is not None and factor is not None:
            previous_close *= factor
        reference = previous_close if previous_close is not None else previous_last
        opens = calendar.session_open(day)
        first = next((bar.close for bar in bars if bar.start >= opens), None)
        if reference is not None and first is not None and split_factor(reference, first) is not None:
            suspected = True
        splits += suspected
        readings += session_readings(
            calendar,
            symbol,
            day,
            bars,
            previous_close,
            suspected_split=suspected,
            daily_volume=None if day_bar is None else day_bar.volume,
        )
    return readings, splits


def _other_basis(daily_close: float | None, last: float | None) -> bool:
    if daily_close is None or last is None:
        return False
    return further_apart(daily_close, last, SAME_BASIS_WITHIN)


def _last_regular_close(
    calendar: TradingCalendar, day: date, bars: Sequence[FiveMinuteBar]
) -> float | None:
    if not bars:
        return None
    opens, closes = calendar.session_open(day), calendar.session_close(day)
    return next((bar.close for bar in reversed(bars) if opens <= bar.start < closes), None)


class _Backfill:
    def __init__(
        self,
        session_factory: async_sessionmaker[AsyncSession],
        source: FiveMinuteSource,
        limiter: Limiter,
        calendar: TradingCalendar,
        clock: Clock,
        report: BackfillReport,
    ) -> None:
        self._session_factory = session_factory
        self._source = source
        self._limiter = limiter
        self._calendar = _CachedCalendar(calendar)
        self._clock = clock
        self.last_session = last_settled_session(calendar, clock.now())
        # The first day of SPY's history: how far back Schwab's reaches.
        self.horizon: date | None = None
        self.report = report

    async def _page(self, symbol: str, start: date, end: date) -> FiveMinuteHistory:
        for attempt in range(1, ATTEMPTS + 1):
            await self._limiter.acquire()
            try:
                return await self._source.five_minute_history(symbol, start, end)
            except Exception as exc:
                if schwab_failure(exc) is not SchwabFailure.TRANSIENT or attempt == ATTEMPTS:
                    raise
                logger.warning("%s: five-minute history failed (%s), trying again", symbol, type(exc).__name__)
        raise AssertionError("unreachable")

    async def history(self, symbol: str) -> FiveMinuteHistory:
        """All the five-minute history Schwab holds of `symbol`: earlier windows are asked while
        a call still brings something older, except that a first answer reaching SPY's first day
        is taken as the whole."""
        first_day = self.last_session - HISTORY
        end = self.last_session
        bars: dict[datetime, FiveMinuteBar] = {}
        broken: set[date] = set()
        pages = 0
        while True:
            oldest = min(bars, default=None)
            try:
                page = await self._page(symbol, first_day, end)
            except Exception as exc:
                # Nothing older than what is held: Schwab refuses a window before its history.
                if bars and schwab_failure(exc) is SchwabFailure.PER_SYMBOL:
                    break
                raise
            broken |= page.broken_days
            # Bars come in time order, so the first says whether the page brought anything older.
            if not page.bars or (oldest is not None and page.bars[0].start >= oldest):
                break
            bars.update((bar.start, bar) for bar in page.bars)
            pages += 1
            # The oldest day held is asked again: a call cut short may have cut into it.
            end = eastern_day(min(bars))
            if end <= first_day or (pages == 1 and self.horizon is not None and end <= self.horizon):
                break
        return FiveMinuteHistory(bars=tuple(bars[start] for start in sorted(bars)), broken_days=frozenset(broken))

    async def fill(self, symbol: str) -> None:
        """Fetch `symbol` and store its readings with its record, in one transaction. A 400 or
        404 is Schwab having no history of it."""
        try:
            history = await self.history(symbol)
        except Exception as exc:
            if schwab_failure(exc) is not SchwabFailure.PER_SYMBOL:
                raise
            history = FiveMinuteHistory()
        if symbol == BENCHMARK:
            if not history.bars:
                raise BackfillStopped(f"Schwab gave no five-minute history of {BENCHMARK}")
            self.horizon = eastern_day(history.bars[0].start)
        readings: list[IntradayReading] = []
        splits = 0
        async with self._session_factory() as session:
            if history.bars:
                daily = await DailyBarRepository(session).list_range(
                    symbol, eastern_day(history.bars[0].start) - SESSION_SEARCH, self.last_session
                )
                readings, splits = stock_readings(
                    self._calendar, symbol, history, {bar.session_date: bar for bar in daily}
                )
            repository = IntradayRepository(session)
            stored = await repository.insert_readings(readings)
            status = BackfillStatus.FILLED if readings else BackfillStatus.EMPTY
            await repository.record_backfill(
                IntradayBackfill(
                    symbol=symbol,
                    status=status,
                    through=self.last_session,
                    requested_as=schwab_symbol(symbol),
                    attempted_at=self._clock.now(),
                )
            )
            await session.commit()
        self.report.readings += stored
        self.report.suspected_splits += splits
        self.report.count(status)

    def settled(self, record: IntradayBackfill) -> bool:
        """Whether the stock's record makes asking again pointless."""
        if record.requested_as != schwab_symbol(record.symbol):
            return False
        if record.status is BackfillStatus.FILLED:
            return record.through >= self.last_session
        return self._clock.now() - record.attempted_at < EMPTY_RETRY

    async def run(self) -> None:
        async with self._session_factory() as session:
            listed = await UniverseRepository(session).latest_symbols()
            records = await IntradayRepository(session).backfills()
        if not listed:
            raise BackfillStopped("no Universe is stored yet")
        report = self.report
        symbols = [symbol for symbol in dict.fromkeys(listed) if symbol != BENCHMARK]
        report.stocks = len(symbols) + 1
        todo = []
        for symbol in symbols:
            record = records.get(symbol)
            if record is None or not self.settled(record):
                todo.append(symbol)
                continue
            report.skipped += 1
            report.count(record.status)
        logger.info(
            "intraday backfill through %s: %d stocks, %d to ask about", self.last_session, report.stocks, len(todo) + 1
        )
        # Always asked, whatever its record: it sets the horizon and proves token and Schwab.
        await self.fill(BENCHMARK)
        logger.info("%s: five-minute history reaches back to %s", BENCHMARK, self.horizon)
        await self._fill_all(todo)

    async def _fill_all(self, todo: Sequence[str]) -> None:
        pending = iter(todo)
        stops: list[Exception] = []
        in_a_row = done = 0

        async def work() -> None:
            nonlocal in_a_row, done
            for symbol in pending:
                if stops:
                    return
                try:
                    await self.fill(symbol)
                    in_a_row = 0
                except Exception as exc:
                    failure = schwab_failure(exc)
                    if failure in (SchwabFailure.TOKEN, SchwabFailure.RATE_LIMITED):
                        stops.append(exc)
                        return
                    logger.warning("%s: backfill failed", symbol, exc_info=True)
                    self.report.failed += 1
                    in_a_row += 1
                    if in_a_row >= MAX_CONSECUTIVE_FAILURES:
                        stops.append(BackfillStopped(f"{in_a_row} stocks in a row failed"))
                        return
                done += 1
                if done % PROGRESS_EVERY == 0:
                    logger.info("intraday backfill: %d of %d stocks done; %s", done, len(todo), self.report)

        async with asyncio.TaskGroup() as workers:
            for _ in range(min(CONCURRENCY, len(todo))):
                workers.create_task(work())
        if stops:
            raise stops[0]


async def backfill_intraday(
    *,
    session_factory: async_sessionmaker[AsyncSession],
    source: FiveMinuteSource,
    limiter: Limiter,
    calendar: TradingCalendar,
    clock: Clock,
    report: BackfillReport | None = None,
) -> BackfillReport:
    """Fill every stock of the latest Universe and SPY. `report` is filled as the run goes, so
    it can be read when the run raises."""
    run = _Backfill(session_factory, source, limiter, calendar, clock, report or BackfillReport())
    await run.run()
    return run.report


async def _run(settings: IngestSettings, report: BackfillReport) -> None:
    clock = SystemClock()
    calendar = ExchangeCalendar()
    engine = build_engine(settings.rs_db_url)
    try:
        session_factory = build_session_factory(engine)
        client = await build_schwab_client(
            settings.schwab_api_key,
            settings.schwab_api_secret.get_secret_value(),
            ReadOnlyTokenStore(SchwabTokenStore(session_factory)),
        )
        client.set_timeout(httpx.Timeout(REQUEST_TIMEOUT_SECONDS))
        await backfill_intraday(
            session_factory=session_factory,
            source=SchwabMarketData(client, calendar),
            limiter=BackgroundLimiter(SchwabBudget(session_factory), settings.schwab_calls_per_minute),
            calendar=calendar,
            clock=clock,
            report=report,
        )
    finally:
        await engine.dispose()


def main(argv: list[str] | None = None) -> int:
    configure_logging("intraday-backfill")
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.parse_args(argv)
    try:
        settings = IngestSettings()
    except ValidationError as exc:
        logger.error("invalid configuration: %s", exc)
        return 2
    report = BackfillReport()
    stopped = True
    try:
        asyncio.run(_run(settings, report))
        stopped = False
    except TOKEN_ERRORS as exc:
        logger.error("intraday backfill stopped: %s; %s", exc, LOGIN_HINT)
    except BackfillStopped as exc:
        logger.error("intraday backfill stopped: %s", exc)
    except Exception:
        logger.error("intraday backfill stopped", exc_info=True)
    print(report)
    if stopped or report.failed:
        print("run it again to resume", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
