"""chains: the evening chain pass and the morning open-interest pass, one fetch record per
optionable underlying.

The roster is the optionable listings of the latest Universe snapshot. Every chain is fetched
whole and unfiltered, and what Schwab will not serve whole goes down a ladder: fetch, retry once, split into three expiry
ranges (the last open-ended), retry each range once, then a Tombstone. A chain is stored only
whole: when any range fails twice the underlying is a Tombstone and none of its ranges is kept.

A 400 or 404 is Schwab's answer about the symbol and an empty chain is an observation; both are
recorded at once and never retried. A dead or missing token propagates out of the pass and is
never a Tombstone, and so does a 429, so a pass that ran out of token or budget stops and a
rerun resumes with what is not recorded.

An underlying and its record are committed together, so a rerun, a restart or a pass a dead
token killed skips every underlying already recorded for the session and pass. A pass is owed
until its deadline; past it the pass writes only Tombstones, so a night that was missed is
recorded as missed and is never caught up. Nothing reruns a pass once a later session's has
started, so every pass first Tombstones what earlier sessions of it left unrecorded (a pass a
429 or a failure stopped, the sessions the daemon was down for), looking back a month: a fetch
record explains every optionable underlying of every session.

The evening pass stores each contract for the session, without its open interest: Schwab sends 0
for most contracts from about 18:10 ET, and a stored 0 cannot be told from a real one. It starts when the session's evening
does (18:05 ET) and is owed until 19:00 ET, before Schwab resets the session's volume to zero
(between 19:00 and 21:00 ET). The morning pass runs the same
ladder from 07:00 ET, once Schwab's open interest has settled, on each trading day's morning,
and stores only each contract's open interest, named by the session it settled for (the last
session before the morning) in its own table; its deadline is that morning's open. It is
the only source of open interest, so a missed morning is a gap that cannot be refilled.

Several underlyings are in flight at once, each worker fetching one underlying through the ladder
and storing it before taking the next, so the pass runs at the shared budget and not at the pace of
one call, one store and the next call. At the deadline a call already in flight finishes and is
recorded (or, when its ladder needs another call, is a Tombstone with the attempts counted); only
underlyings no worker had started are Tombstones with no attempts. A 429 or a dead token stops the
workers from taking another underlying and the pass raises once those in flight have settled.

The pass reports each of its own underlyings' outcomes into the `SweepTally` it is given, one
entry per underlying (not per call), for the job to judge once the pass ends: above about 5% of
the underlyings Tombstoned is Schwab failing. Earlier sessions' Tombstones are not counted.
"""

import asyncio
import logging
from collections.abc import Sequence
from dataclasses import dataclass
from datetime import date, datetime, timedelta
from typing import Protocol

from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from rs_domain import (
    ChainFetchRecord,
    ChainPass,
    Clock,
    FetchStatus,
    OpenInterest,
    OptionContract,
    TradingCalendar,
    UniverseHeader,
)
from rs_ingest.monitored import tally_outcome
from rs_ingest.rate_limit import RateLimiter
from rs_ingest.sessions import chain_deadline, last_evening_session, morning_slot
from rs_observability import SweepTally
from rs_persistence import ChainRepository, UniverseRepository
from rs_sources.schwab import (
    OptionChain,
    SchwabFailure,
    SchwabResponseError,
    schwab_failure,
)

logger = logging.getLogger(__name__)

# Days after the session that end the first two expiry ranges of the ladder; the third is open-ended.
LADDER_DAYS = (30, 180)
# Calls spent on one request of the ladder (the whole chain, then each range): fetch, retry once.
ATTEMPTS = 2
# Underlyings fetched at once. The budget (120 calls a minute) spaces the calls, so this only has to
# cover the calls Schwab takes to answer: a chain taking several seconds needs about ten in flight.
CONCURRENCY = 16
# Progress is logged this often during a long pass.
PROGRESS_EVERY = 500
# How far back a pass looks for earlier sessions' underlyings left with no record. A month covers
# any outage short of rebuilding the host, and each earlier session costs one statement per pass.
LEFTOVER_LOOK_BACK = timedelta(days=31)
# Underlyings named in a log line, at most.
LOGGED_NAMES = 10


class ChainSource(Protocol):
    async def chain(self, symbol: str, start: date | None = None, end: date | None = None) -> OptionChain: ...


@dataclass
class ChainPassReport:
    session: date | None = None
    roster: int = 0
    # Underlyings an earlier run of the pass had already recorded.
    already_recorded: int = 0
    ok: int = 0
    empty: int = 0
    rejected: int = 0
    # The ladder ran out of attempts.
    failed: int = 0
    # Tombstones written because the deadline came before the chain could be fetched.
    past_deadline: int = 0
    # Contracts stored (the morning pass's open-interest rows, one per contract).
    contracts: int = 0
    calls: int = 0
    # Tombstones written for underlyings earlier sessions of the pass left unrecorded; they are
    # not this pass's and are not judged with it.
    earlier_tombstones: int = 0
    elapsed: timedelta = timedelta(0)

    @property
    def chains_per_minute(self) -> float | None:
        """Underlyings the pass fetched (a Tombstone for the deadline made no call) a minute; None before any time passed."""
        fetched = self.ok + self.empty + self.rejected + self.failed
        minutes = self.elapsed.total_seconds() / 60
        return fetched / minutes if minutes > 0 else None


class _Rejected(Exception):
    """Schwab answered 400 or 404 for the symbol."""


class _PastDeadline(Exception):
    """The deadline came before a call could be made."""


@dataclass
class _Fetched:
    status: FetchStatus
    contracts: tuple[OptionContract, ...] = ()
    # One for each of the contracts.
    open_interest: tuple[OpenInterest, ...] = ()
    attempts: int = 0
    past_deadline: bool = False


def expiry_ranges(session: date) -> tuple[tuple[date, date | None], ...]:
    """The ladder's three expiry ranges: within 30 days of the session, 31 to 180 days, and everything after."""
    near, mid = LADDER_DAYS
    return (
        (session, session + timedelta(days=near)),
        (session + timedelta(days=near + 1), session + timedelta(days=mid)),
        (session + timedelta(days=mid + 1), None),
    )


async def sweep_evening_chains(
    *,
    session_factory: async_sessionmaker[AsyncSession],
    source: ChainSource,
    limiter: RateLimiter,
    calendar: TradingCalendar,
    clock: Clock,
    tally: SweepTally,
) -> ChainPassReport:
    session = last_evening_session(calendar, clock.now())
    return await _sweep(
        ChainPass.EVENING,
        session,
        chain_deadline(session),
        session_factory=session_factory,
        source=source,
        limiter=limiter,
        calendar=calendar,
        clock=clock,
        tally=tally,
    )


async def sweep_morning_open_interest(
    *,
    session_factory: async_sessionmaker[AsyncSession],
    source: ChainSource,
    limiter: RateLimiter,
    calendar: TradingCalendar,
    clock: Clock,
    tally: SweepTally,
) -> ChainPassReport:
    session, deadline = morning_slot(calendar, clock.now())
    return await _sweep(
        ChainPass.MORNING,
        session,
        deadline,
        session_factory=session_factory,
        source=source,
        limiter=limiter,
        calendar=calendar,
        clock=clock,
        tally=tally,
    )


async def _sweep(
    chain_pass: ChainPass,
    session: date,
    deadline: datetime,
    *,
    session_factory: async_sessionmaker[AsyncSession],
    source: ChainSource,
    limiter: RateLimiter,
    calendar: TradingCalendar,
    clock: Clock,
    tally: SweepTally,
) -> ChainPassReport:
    report = ChainPassReport(session=session)
    report.earlier_tombstones = await _tombstone_earlier_sessions(session_factory, calendar, clock, chain_pass, session)
    label = f"{chain_pass.value} chains of {session}"
    async with session_factory() as db:
        universe = UniverseRepository(db)
        header = await universe.latest_header()
        if header is None:
            logger.warning("%s: no Universe stored yet, nothing to fetch", label)
            return report
        roster = sorted(await universe.optionable_symbols(header.snapshot_date))
        recorded = await ChainRepository(db).recorded_underlyings(session, chain_pass)
    report.roster = len(roster)
    todo = [symbol for symbol in roster if symbol not in recorded]
    report.already_recorded = len(roster) - len(todo)

    logger.info(
        "%s: %d optionable underlyings from the Universe of %s, %d already recorded, deadline %s",
        label, len(roster), header.snapshot_date, report.already_recorded, deadline,
    )
    started = clock.now()
    pending = iter(todo)
    failures: list[Exception] = []
    handled = 0

    async def work() -> None:
        nonlocal handled
        # A worker takes the next underlying only while no other worker has failed; `next` is not
        # awaited, so no two workers take the same one.
        for symbol in pending:
            if failures:
                return
            try:
                if clock.now() >= deadline:
                    fetched = _Fetched(FetchStatus.FAILED, past_deadline=True)
                else:
                    try:
                        fetched = await _Ladder(source, limiter, clock, deadline, session, report).fetch(symbol)
                    except Exception as exc:
                        # A dead token or a 429 gets out of the ladder; the 429 is Schwab failing. Anything
                        # else is a bug, which aborts the pass and is no verdict on Schwab.
                        if (failure := schwab_failure(exc)) is not SchwabFailure.TRANSIENT:
                            tally_outcome(tally, failure)
                        raise
                await _store(session_factory, clock, chain_pass, session, symbol, fetched)
            except Exception as exc:
                failures.append(exc)
                return
            _count(report, tally, fetched)
            handled += 1
            if handled % PROGRESS_EVERY == 0:
                logger.info("%s: %d of %d underlyings done", label, handled, len(todo))

    try:  # the partial report is worth logging when a 429 or a dead token ends the pass
        async with asyncio.TaskGroup() as workers:
            for _ in range(min(CONCURRENCY, len(todo))):
                workers.create_task(work())
        if failures:
            for other in failures:
                logger.error("%s: a worker failed: %r", label, other)
            # Schwab's own failure (a dead token, a 429) is what the daemon acts on, so it is raised first.
            raise min(failures, key=lambda exc: schwab_failure(exc) is SchwabFailure.TRANSIENT)
    finally:
        report.elapsed = clock.now() - started
        _log(label, report)
    return report


async def _tombstone_earlier_sessions(
    session_factory: async_sessionmaker[AsyncSession],
    calendar: TradingCalendar,
    clock: Clock,
    chain_pass: ChainPass,
    session: date,
) -> int:
    """Tombstone every optionable underlying an earlier session of the pass left with no record.

    A pass a 429 or a failure stopped, and the sessions the daemon was down for, are never run
    again, and every earlier session is past its deadline. Each session's roster is the Universe
    its pass reads when it starts at its slot, looking back at most LEFTOVER_LOOK_BACK and never
    before the pass's first record. Returns how many Tombstones were written.
    """
    async with session_factory() as db:
        first = await ChainRepository(db).first_session(chain_pass)
    if first is None or first >= session:
        return 0
    start = max(first, session - LEFTOVER_LOOK_BACK)
    written = 0
    for day in calendar.sessions_in_range(start, session - timedelta(days=1)):
        async with session_factory() as db:
            header = await _slot_universe(UniverseRepository(db), chain_pass, day)
            if header is None:
                continue
            missed = await ChainRepository(db).tombstone_unrecorded(day, chain_pass, header.snapshot_date, clock.now())
            await db.commit()
        if missed:
            logger.warning(
                "%s chains of %s: %d optionable underlyings of the Universe of %s had no record; "
                "Tombstoned as missed: %s",
                chain_pass.value, day, len(missed), header.snapshot_date, _first_names(missed),
            )
            written += len(missed)
    return written


async def _slot_universe(universe: UniverseRepository, chain_pass: ChainPass, session: date) -> UniverseHeader | None:
    """The Universe a pass of `session` reads when it starts at its slot.

    The evening starts before the night's snapshot is stored, so it reads the one before (or the
    night's, when there is none before); the morning starts after, so it reads the night's.
    """
    after_night = session + timedelta(days=1)
    if chain_pass is ChainPass.EVENING:
        return await universe.latest_header(before=session) or await universe.latest_header(before=after_night)
    return await universe.latest_header(before=after_night)


class _Ladder:
    """One underlying's calls: the whole chain, and when that fails twice its three expiry ranges.

    One instance per underlying, so underlyings in flight together never share an attempt count.
    """

    def __init__(
        self,
        source: ChainSource,
        limiter: RateLimiter,
        clock: Clock,
        deadline: datetime,
        session: date,
        report: ChainPassReport,
    ) -> None:
        self._source = source
        self._limiter = limiter
        self._clock = clock
        self._deadline = deadline
        self._session = session
        self._report = report
        self._attempts = 0

    async def fetch(self, symbol: str) -> _Fetched:
        """The underlying's chain, or the Tombstone or rejection that explains why there is none."""
        try:
            whole = await self._request(symbol, None, None)
            if whole is not None:
                return _fetched([whole], self._attempts)
            parts: list[OptionChain] = []
            for start, end in expiry_ranges(self._session):
                part = await self._request(symbol, start, end)
                if part is None:
                    logger.warning("%s: the chain failed whole and in ranges, recording a Tombstone", symbol)
                    return _Fetched(FetchStatus.FAILED, attempts=self._attempts)
                parts.append(part)
        except _Rejected:
            return _Fetched(FetchStatus.REJECTED, attempts=self._attempts)
        except _PastDeadline:
            return _Fetched(FetchStatus.FAILED, attempts=self._attempts, past_deadline=True)
        return _fetched(parts, self._attempts)

    async def _request(self, symbol: str, start: date | None, end: date | None) -> OptionChain | None:
        """One request of the ladder, tried again once; None when both tries failed."""
        for _ in range(ATTEMPTS):
            await self._limiter.acquire()
            if self._clock.now() >= self._deadline:
                raise _PastDeadline
            self._attempts += 1
            self._report.calls += 1
            try:
                chain = await self._source.chain(symbol, start, end)
            except Exception as exc:
                match schwab_failure(exc):
                    case SchwabFailure.TOKEN:
                        raise  # the daemon pauses Schwab jobs on this; never a Tombstone
                    case SchwabFailure.RATE_LIMITED:
                        raise  # over budget: stop; a rerun resumes, or the next session Tombstones the rest
                    case SchwabFailure.PER_SYMBOL:
                        logger.info("%s: Schwab refuses the chain: %s", symbol, exc)
                        raise _Rejected from exc
                    case SchwabFailure.TRANSIENT if isinstance(exc, SchwabResponseError):
                        logger.warning("%s: chain request failed: %s", symbol, exc)
                    case SchwabFailure.TRANSIENT:
                        logger.exception("%s: chain request failed", symbol)
            else:
                if chain.truncated:
                    logger.warning("%s: Schwab flags the chain as truncated", symbol)
                return chain
        return None


def _fetched(parts: Sequence[OptionChain], attempts: int) -> _Fetched:
    # Ranges never overlap, but a repeated option symbol must not fail the whole underlying's store.
    contracts = {c.option_symbol: c for part in parts for c in part.contracts}
    interest = {i.option_symbol: i for part in parts for i in part.open_interest}
    status = FetchStatus.OK if contracts else FetchStatus.EMPTY
    return _Fetched(status, tuple(contracts.values()), tuple(interest.values()), attempts)


async def _store(
    session_factory: async_sessionmaker[AsyncSession],
    clock: Clock,
    chain_pass: ChainPass,
    session: date,
    symbol: str,
    fetched: _Fetched,
) -> None:
    record = ChainFetchRecord(
        session_date=session,
        chain_pass=chain_pass,
        underlying=symbol,
        status=fetched.status,
        attempts=fetched.attempts,
        contract_count=len(fetched.contracts),
        fetched_at=clock.now(),
    )
    async with session_factory() as db:
        repository = ChainRepository(db)
        if chain_pass is ChainPass.EVENING:
            await repository.store(record, fetched.contracts)
        else:
            await repository.store_open_interest(record, fetched.open_interest)
        await db.commit()


def _count(report: ChainPassReport, tally: SweepTally, fetched: _Fetched) -> None:
    report.contracts += len(fetched.contracts)
    failure = None  # Schwab answered; even a 400 or an empty chain is an observation or the stock's, not Schwab's
    if fetched.past_deadline:
        report.past_deadline += 1
        failure = SchwabFailure.TRANSIENT
    elif fetched.status is FetchStatus.FAILED:
        report.failed += 1
        failure = SchwabFailure.TRANSIENT
    elif fetched.status is FetchStatus.REJECTED:
        report.rejected += 1
        failure = SchwabFailure.PER_SYMBOL
    elif fetched.status is FetchStatus.OK:
        report.ok += 1
    else:
        report.empty += 1
    tally_outcome(tally, failure)


def _first_names(symbols: Sequence[str]) -> str:
    """The first LOGGED_NAMES of `symbols`, and how many more there are."""
    shown = ", ".join(symbols[:LOGGED_NAMES])
    return shown + (f" (+{len(symbols) - LOGGED_NAMES} more)" if len(symbols) > LOGGED_NAMES else "")


def _log(label: str, report: ChainPassReport) -> None:
    rate = report.chains_per_minute
    logger.info(
        "%s: %d underlyings in the roster, %d already recorded, %d ok, %d empty, %d rejected, "
        "%d failed, %d past the deadline, %d contracts or open-interest rows stored, %d calls, "
        "%d Tombstones for earlier sessions, %s chains a minute over %s",
        label,
        report.roster,
        report.already_recorded,
        report.ok,
        report.empty,
        report.rejected,
        report.failed,
        report.past_deadline,
        report.contracts,
        report.calls,
        report.earlier_tombstones,
        "no" if rate is None else f"{rate:.1f}",
        report.elapsed,
    )
