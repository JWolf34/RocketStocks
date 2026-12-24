"""daily_bars: daily history for every listing of the latest Universe, seeded from 1990.

Each run is a catch-up, not a per-day append: it works out from the stored bars and requests
what is missing up to the last settled session and fetches only that, so the evening's run, the
startup run and a rerun are the same code, a rerun with nothing new makes no Schwab call, and a
pass that stopped resumes where it left off. SPY goes first, then the stocks held in paper
trading, then the stocks a measured Trigger ever hit (the Outcomes read only those), then the
rest of the Universe.

A symbol with no bars asks from SEED_START and Schwab serves what it has: the seed is the same
one call as a tail, with more rows. A symbol whose history begins after the seed is extended
back, unless Schwab was already asked for that start and has nothing earlier: a young listing is
asked once. Bars of a listing that has left the Universe stay; the pass just stops asking.

A symbol Schwab cannot price is asked again after UNPRICED_RETRY, or on the next run when
Schwab's spelling of it has changed since it was refused. The source spells each request
(`BRK.B` is asked as `BRK/B`); bars are stored under the Universe's own symbol.

A symbol's bars are written in one transaction, one commit per symbol, so a write never
decompresses more than that symbol's own history (Timescale aborts a transaction that
decompresses more than 100,000 tuples).

Schwab's history is split-adjusted as of the moment it is fetched, so a split after bars were
stored leaves them at the old scale (a reverse split, common among Popularity names, is the
worst case). A tail fetch therefore starts a few sessions before the newest stored bar, and the
overlap's closes are compared with the stored ones: when they disagree the symbol's stored bars
are replaced by a fresh full fetch. The overlap rides on the call the tail needs anyway. A tail
that shares no session with the stored bars at all is a ticker reused by another company and
replaces the history the same way; the old company's bars are not kept.

The same comparison settles paper trading: a repair that is a split corrects the accounts that
held the stock, and a hold on it ends, in the transaction that writes the bars.

The pass stops at the stop time (`rs_ingest.sessions.bars_stop_time`), before the morning pass
starts at 07:00 ET, and the next evening resumes it.
"""

import logging
from collections import Counter
from collections.abc import Iterable, Sequence
from dataclasses import dataclass, field
from datetime import date, datetime, timedelta
from typing import Protocol

from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from rs_analysis.splits import CLOSE_TOLERANCE
from rs_domain import BENCHMARK, VOLUME_SURGE, Clock, StoredDailyBar, TradingCalendar
from rs_ingest.measured_triggers import POPULARITY
from rs_ingest.rate_limit import RateLimiter
from rs_ingest.sessions import last_settled_session
from rs_ingest.splits import found_split, held_symbols, settle_split
from rs_persistence import CandidateRepository, DailyBarRepository, UniverseRepository
from rs_sources.schwab import (
    DailyHistory,
    SchwabFailure,
    SchwabResponseError,
    schwab_failure,
    schwab_symbol,
)

logger = logging.getLogger(__name__)

# A symbol with no bars asks from here; Schwab serves what it has (about 30 years of daily history).
SEED_START = date(1990, 1, 1)
# Progress is logged this often during a long catch-up.
PROGRESS_EVERY = 100
# A symbol Schwab cannot price is asked about again this often, never sooner under the same spelling.
UNPRICED_RETRY = timedelta(days=7)
# Schwab's daily history is split-adjusted as of the fetch (measured on four known splits).
PRICES_ADJUSTED = True
# A tail fetch re-reads this many of the newest stored sessions. A split rescales every earlier
# close, so one session would show it; three keep a single vendor correction or a halted session
# from deciding it, and cost almost nothing on a call the tail makes anyway.
OVERLAP_SESSIONS = 3
# Calendar days that always hold OVERLAP_SESSIONS sessions (holiday weeks included).
OVERLAP_CALENDAR_DAYS = 10


class DailyHistorySource(Protocol):
    async def daily_history(self, symbol: str, start: date, end: date) -> DailyHistory: ...


class DailyBarsError(Exception):
    """Some symbols could not be fetched; the rest of the run was kept."""


class _Stopped(Exception):
    """The stop time came before a call could be made."""


@dataclass
class DailyBarsReport:
    needed: int = 0
    fetched: int = 0
    bars_inserted: int = 0
    repaired: int = 0
    reused: int = 0
    rejected: Counter[str] = field(default_factory=Counter)
    unpriced: int = 0
    deferred: int = 0
    failed: list[str] = field(default_factory=list)
    # Symbols still to fetch when the stop time came; the next run resumes with them.
    left: int = 0


async def triggered_tickers(session_factory: async_sessionmaker[AsyncSession], now: datetime) -> set[str]:
    """Every ticker a measured Trigger ever hit over its stored history. Volume surge's replay
    is too heavy for the daemon, so its hits are the stored candidates and measured cases."""
    popularity = {event.ticker async for event in POPULARITY.history(session_factory, now)}
    async with session_factory() as session:
        volume = await CandidateRepository(session).hit_symbols(VOLUME_SURGE)
    return popularity | volume


async def bar_scope(
    session_factory: async_sessionmaker[AsyncSession], held: Iterable[str], triggered: Iterable[str]
) -> list[str]:
    """Symbols to keep bars for, in fetch order: the benchmark, the stocks held in paper trading,
    the Triggered stocks, then the rest of the latest Universe. A held or Triggered stock that
    has left the Universe is still kept up."""
    async with session_factory() as session:
        universe = await UniverseRepository(session).latest()
    if universe is None:
        logger.warning("daily_bars: no Universe stored yet; fetching the benchmark and Triggered stocks only")
    listed = {listing.symbol for listing in universe.listings} if universe is not None else set()
    held = set(held) - {BENCHMARK}
    first = [BENCHMARK, *sorted(held), *sorted(set(triggered) - held - {BENCHMARK})]
    return first + sorted(listed - set(first))


def _overlap_start(calendar: TradingCalendar, last: date) -> date:
    """The oldest of the OVERLAP_SESSIONS sessions ending at `last`."""
    sessions = calendar.sessions_in_range(last - timedelta(days=OVERLAP_CALENDAR_DAYS), last)
    return sessions[-OVERLAP_SESSIONS:][0] if sessions else last


def _fetch_from(
    stored: tuple[date, date] | None,
    requested: date | None,
    last_session: date,
    calendar: TradingCalendar,
) -> date | None:
    """Where this symbol's fetch must start, or None when it is complete.

    History that begins after the seed is extended back, unless Schwab was
    already asked from the seed: a listing younger than that has nothing
    earlier, and must not be asked every night. A tail fetch starts inside the
    stored bars so that it overlaps them.
    """
    if stored is None:
        return SEED_START
    first, last = stored
    if first > SEED_START and (requested is None or requested > SEED_START):
        return SEED_START
    if last < last_session:
        return _overlap_start(calendar, last)
    return None


def _to_stored(history: DailyHistory, symbol: str, fetched_at: datetime) -> list[StoredDailyBar]:
    """The answer's bars under the Universe's `symbol`, not the spelling the request used."""
    return [
        StoredDailyBar(
            symbol=symbol,
            session_date=bar.session_date,
            open=bar.open,
            high=bar.high,
            low=bar.low,
            close=bar.close,
            volume=bar.volume,
            fetched_at=fetched_at,
            adjusted=PRICES_ADJUSTED,
        )
        for bar in history.bars
    ]


def _off(stored: float, fresh: float) -> bool:
    return abs(stored - fresh) > CLOSE_TOLERANCE * fresh


def _compared(held: Sequence[StoredDailyBar], history: DailyHistory) -> list[tuple[StoredDailyBar, float]]:
    """Each stored bar with the fresh close of the same session; sessions the answer lacks are left out."""
    fresh = {bar.session_date: bar.close for bar in history.bars}
    return [(bar, fresh[bar.session_date]) for bar in held if bar.session_date in fresh]


def _unpriced_reason(history: DailyHistory) -> str:
    if not history.rejects:
        return "no_history"
    return "all_rejected:" + ",".join(sorted({r.reason.value for r in history.rejects}))


async def sync_daily_bars(
    *,
    session_factory: async_sessionmaker[AsyncSession],
    source: DailyHistorySource,
    limiter: RateLimiter,
    calendar: TradingCalendar,
    clock: Clock,
    stop_at: datetime,
) -> DailyBarsReport:
    now = clock.now()
    last_session = last_settled_session(calendar, now)
    logger.info("daily_bars: replaying the Triggers to find the stocks to fetch first")
    async with session_factory() as session:
        held = await held_symbols(session)
    scope = await bar_scope(session_factory, held, await triggered_tickers(session_factory, now))
    report = DailyBarsReport(needed=len(scope))

    async with session_factory() as session:
        repo = DailyBarRepository(session)
        stored = await repo.session_bounds(scope)
        requested = await repo.earliest_requested(scope)
        unpriced = {u.symbol: u for u in await repo.list_unpriced()}

    todo: list[tuple[str, date]] = []
    for symbol in scope:
        start = _fetch_from(stored.get(symbol), requested.get(symbol), last_session, calendar)
        if start is None:
            continue
        previous = unpriced.get(symbol)
        if (
            symbol not in stored
            and previous is not None
            and previous.requested_as == schwab_symbol(symbol)
            and now - previous.last_attempt < UNPRICED_RETRY
        ):
            report.deferred += 1
            continue
        todo.append((symbol, start))

    if len(todo) > PROGRESS_EVERY:
        logger.info("daily_bars: %d of %d symbols to fetch, one call each", len(todo), len(scope))

    async def fetch(symbol: str, start: date) -> DailyHistory | None:
        """One paced call; None when the symbol was refused or failed and has been accounted for."""
        await limiter.acquire()
        if clock.now() >= stop_at:
            raise _Stopped
        try:
            history = await source.daily_history(symbol, start, last_session)
        except Exception as exc:
            match schwab_failure(exc):
                case SchwabFailure.TOKEN:
                    raise  # the daemon pauses Schwab jobs on this
                case SchwabFailure.RATE_LIMITED:
                    raise  # over budget: stop, the next run resumes
                case SchwabFailure.PER_SYMBOL if isinstance(exc, SchwabResponseError):
                    # Schwab will never price the symbol. A 400 can also be our own bad request,
                    # so the reason stays visible in the log.
                    logger.warning("%s: Schwab refuses the symbol: %s", symbol, exc)
                    if symbol not in stored:
                        await _record_unpriced(session_factory, symbol, f"http_{exc.status_code}", clock.now())
                        report.unpriced += 1
                    return None
                case SchwabFailure.TRANSIENT if isinstance(exc, SchwabResponseError):
                    logger.warning("%s: daily history failed: %s", symbol, exc)
                case SchwabFailure.TRANSIENT:
                    logger.exception("%s: daily history failed", symbol)
            report.failed.append(symbol)
            return None
        report.rejected.update(r.reason.value for r in history.rejects)
        return history

    done = 0
    try:  # the partial report is worth logging when a 429, a dead token or the stop time ends the run
        for done, (symbol, start) in enumerate(todo):
            if done and done % PROGRESS_EVERY == 0:
                logger.info("daily_bars: %d of %d symbols done", done, len(todo))
            history = await fetch(symbol, start)
            if history is None:
                continue
            report.fetched += 1

            replacing: str | None = None
            stale: list[tuple[StoredDailyBar, float]] = []
            if symbol in stored and history.bars:
                async with session_factory() as session:
                    overlap = await DailyBarRepository(session).list_range(
                        symbol, history.bars[0].session_date, stored[symbol][1]
                    )
                compared = _compared(overlap, history)
                if not compared:
                    # Another company on a reused ticker, or a stock that was halted for the whole
                    # overlap: either way these bars cannot be told to continue the stored ones.
                    logger.warning(
                        "%s: no session in common with the stored bars (stored through %s, Schwab's answer starts %s): "
                        "replacing them with a fresh fetch from %s",
                        symbol, stored[symbol][1], history.bars[0].session_date, SEED_START,
                    )
                    replacing = "reused"
                elif stale := [(bar, close) for bar, close in compared if _off(bar.close, close)]:
                    bar, fresh = stale[0]
                    logger.warning(
                        "%s: stored bars no longer match Schwab (%d of %d overlap sessions, %s closed %.4f stored "
                        "against %.4f now): replacing them with a fresh fetch from %s",
                        symbol, len(stale), len(compared), bar.session_date, bar.close, fresh, SEED_START,
                    )
                    replacing = "split"
                if replacing is not None:
                    if start > SEED_START:
                        start = SEED_START
                        history = await fetch(symbol, start)
                        if history is None:
                            continue  # the stored bars stay as they are and the next run tries again
                    if not history.bars:
                        logger.warning("%s: the fresh fetch came back empty, keeping the stored bars", symbol)
                        continue

            async with session_factory() as session:
                repo = DailyBarRepository(session)
                split = None
                if replacing == "split":
                    closes = {bar.session_date: bar.close for bar in history.bars}
                    split = await found_split(session, calendar, symbol, *stale[-1], closes)
                # First, so the accounts' lock is taken before anything is written.
                if split is not None or symbol in held:
                    through = history.bars[-1].session_date if history.bars else None
                    await settle_split(session, calendar, symbol, split, through, clock.now())
                if replacing is not None:
                    report.bars_inserted += await repo.replace_symbol(
                        symbol, _to_stored(history, symbol, clock.now())
                    )
                    if replacing == "reused":
                        report.reused += 1
                    else:
                        report.repaired += 1
                elif history.bars:
                    report.bars_inserted += await repo.insert_many(_to_stored(history, symbol, clock.now()))
                if history.bars:
                    await repo.clear_unpriced(symbol)
                await repo.record_request(symbol, start)
                await session.commit()
            if not history.bars and symbol not in stored:
                await _record_unpriced(session_factory, symbol, _unpriced_reason(history), clock.now())
                report.unpriced += 1
    except _Stopped:
        report.left = len(todo) - done
        logger.info(
            "daily_bars: stop time %s reached with %d of %d symbols left; the next run resumes them",
            stop_at, report.left, len(todo),
        )
    finally:
        _log(report, last_session)
    if report.failed:
        raise DailyBarsError(f"{len(report.failed)} of {len(todo)} symbols failed: {_head(report.failed)}")
    return report


async def _record_unpriced(
    session_factory: async_sessionmaker[AsyncSession], symbol: str, reason: str, now: datetime
) -> None:
    async with session_factory() as session:
        await DailyBarRepository(session).record_unpriced(symbol, reason, now, requested_as=schwab_symbol(symbol))
        await session.commit()


def _head(symbols: Iterable[str], limit: int = 10) -> str:
    shown = list(symbols)
    return ", ".join(shown[:limit]) + (f" (+{len(shown) - limit} more)" if len(shown) > limit else "")


def _log(report: DailyBarsReport, last_session: date) -> None:
    logger.info(
        "daily_bars through %s: %d symbols in scope, %d fetched, %d bars inserted, %d repaired, "
        "%d replaced (reused ticker), %d unpriced, %d unpriced deferred, %d left at the stop time, %d failed",
        last_session,
        report.needed,
        report.fetched,
        report.bars_inserted,
        report.repaired,
        report.reused,
        report.unpriced,
        report.deferred,
        report.left,
        len(report.failed),
    )
    if report.rejected:
        logger.warning("daily_bars rejected bars (never stored): %s", dict(report.rejected))
