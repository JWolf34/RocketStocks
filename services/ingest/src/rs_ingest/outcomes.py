"""The nightly Outcomes job: for each Trigger of `measured_triggers`, find every case,
measure it against the stored daily bars and rewrite the Trigger version's Outcomes
and Track records, one for each kind of the Trigger's hits.

A case is the first candidate of the Trigger version on a stock on an Eastern day,
timed at its post (the Alert's `posted_at`) when it was posted and at its hit
otherwise, so an Alert that never posts (stale, or abandoned after its sends failed)
still counts, timed at its hit. Cases come from a replay of the rule over the Trigger's
whole stored history (for Popularity, snapshots of both origins), merged with the candidates
the live poll stored: one case per stock and day however many of those saw it. A case is
live when the live poll stored a candidate for it; the rest are replayed history, which the
Track record discloses because the rule was written having seen it. The benchmark itself is no case:
its excess over itself is always zero. A stock whose Alert is still pending or sending and
whose hit is younger than the stale limit is held back, since its post time is not known
yet; past the limit the row can never post, so its case is timed at its hit.

A case's kind is that of the hit it is timed by: the hit that posted, or the day's first
hit when none did. Only the Trigger's own Alerts and hits count, never another's on the
same stock.

A Trigger measured to the close also takes each case from the first reading after its
time to that day's last, less SPY's over the same two marks. A case with no mark between
it and the last, or without one of those four readings, has none.

The measure itself is `rs_analysis.outcomes`. Everything is recomputed from the
stored history, candidates, Alerts and bars, then written in one transaction,
so a rerun, a restart or a crash mid-run leaves either the last Track record or the
new one, and a late bar, a late import or a corrected bar flows into the next run.

It runs as a subprocess (`python -m rs_ingest.outcomes`, see rs_ingest.track_record):
reading a year of Popularity or months of intraday readings and replaying a rule over
them is CPU-heavy Python that would stall the daemon's event loop.
"""

import asyncio
import logging
import os
import sys
from collections.abc import Sequence
from dataclasses import dataclass
from datetime import date, datetime, timedelta
from itertools import batched
from operator import itemgetter

from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from rs_analysis.outcomes import (
    HORIZONS,
    HorizonResult,
    SessionGrid,
    Status,
    align,
    measure_case,
    rest_of_day_excess,
    summarize,
    summarize_rest_of_day,
)
from rs_domain import (
    ALERT_STALE_AFTER,
    Clock,
    Delivery,
    Outcome,
    SystemClock,
    TrackRecord,
    TradingCalendar,
    eastern_day,
    session_marks,
)
from rs_ingest.daily_bars import BENCHMARK
from rs_ingest.measured_triggers import MeasuredTrigger, measured_triggers
from rs_ingest.sessions import last_settled_session
from rs_ingest.settings import VolumeSurgeVariables
from rs_ingest.volume_surge import VolumeSurgeSettings
from rs_observability import configure_logging
from rs_persistence import (
    AlertRepository,
    CandidateRepository,
    DailyBarRepository,
    IntradayRepository,
    TrackRecordRepository,
    build_engine,
    build_session_factory,
)
from rs_sources import ExchangeCalendar

logger = logging.getLogger(__name__)

DSN_VARIABLE = "RS_DB_URL"
# Calendar days that always hold the 250 sessions a case's typical move is measured over (plus
# slack, holiday weeks included): the grid starts this long before the first case.
LOOKBACK_CALENDAR_DAYS = 400
# Stocks whose daily bars are read at a time.
BARS_BATCH = 100
# Calendar days of sessions past today the grid holds: a case entered tomorrow
# still needs its 20th session, with holidays to spare.
GRID_AHEAD_DAYS = 60


class OutcomesError(RuntimeError):
    """The Outcomes cannot be measured on what is stored (the message says what to fix)."""


@dataclass(frozen=True)
class Case:
    symbol: str
    day: date
    hit_at: datetime
    case_at: datetime
    live: bool
    kind: str = ""


async def discover_cases(
    session_factory: async_sessionmaker[AsyncSession], now: datetime, measured_trigger: MeasuredTrigger
) -> tuple[list[Case], int]:
    """Every case of the current rule version, oldest day first, and how many were held back."""
    replayed: dict[tuple[str, date], tuple[datetime, Sequence[str]]] = {}
    async for event in measured_trigger.history(session_factory, now):
        key = (event.ticker, eastern_day(event.polled_at))
        if key not in replayed or event.polled_at < replayed[key][0]:
            replayed[key] = (event.polled_at, event.fired)
    async with session_factory() as session:
        candidates = CandidateRepository(session)
        stored = await candidates.first_hits_by_day(measured_trigger.trigger, measured_trigger.rule_version)
        posted = await candidates.posted_fired_by_day(measured_trigger.trigger, measured_trigger.rule_version)
        posts = await AlertRepository(session).posts_by_day(measured_trigger.trigger, measured_trigger.rule_version)

    cases: list[Case] = []
    held_back = 0
    for key in sorted(replayed.keys() | stored.keys(), key=lambda k: (k[1], k[0])):
        symbol, day = key
        if symbol == BENCHMARK:
            continue
        # The day's first hit; at the same mark, what the live poll stored over the replay.
        hit_at, fired = min((hits[key] for hits in (stored, replayed) if key in hits), key=itemgetter(0))
        case_at = hit_at
        post = posts.get(key)
        if post is not None and post.delivery is Delivery.POSTED and post.posted_at is not None:
            case_at = post.posted_at
            fired = posted.get(key, fired)
        elif post is not None and post.delivery in (Delivery.PENDING, Delivery.SENDING):
            if now - post.triggered_at <= ALERT_STALE_AFTER:
                held_back += 1  # may still post; its time is not known yet
                continue
        cases.append(Case(symbol, day, hit_at, case_at, live=key in stored, kind=measured_trigger.kind_of(fired)))
    return cases, held_back


async def measure_cases(
    session_factory: async_sessionmaker[AsyncSession],
    calendar: TradingCalendar,
    now: datetime,
    cases: list[Case],
    measured_trigger: MeasuredTrigger,
) -> tuple[list[tuple[Case, list[HorizonResult]]], list[Outcome]]:
    """Every case with each horizon's result, and the Outcomes among them."""
    results: list[tuple[Case, list[HorizonResult]]] = []
    outcomes: list[Outcome] = []
    if not cases:
        return results, outcomes

    start = min(case.day for case in cases) - timedelta(days=LOOKBACK_CALENDAR_DAYS)
    grid = SessionGrid.build(calendar, start, eastern_day(now) + timedelta(days=GRID_AHEAD_DAYS))
    settled = grid.index_of(last_settled_session(calendar, now))
    if settled is None:
        raise OutcomesError("the last settled session is outside the session grid")

    by_symbol: dict[str, list[Case]] = {}
    for case in cases:
        by_symbol.setdefault(case.symbol, []).append(case)

    async with session_factory() as session:
        bars = DailyBarRepository(session)
        benchmark_bars = await bars.list_range(BENCHMARK, grid.days[0], grid.days[-1])
        if not benchmark_bars:
            raise OutcomesError(f"no {BENCHMARK} daily bars stored; the evening sweep has not fetched the benchmark's bars")
        benchmark = align(grid, benchmark_bars)
        for symbols in batched(sorted(by_symbol), BARS_BATCH, strict=False):
            stored = await bars.list_many(symbols, grid.days[0], grid.days[-1])
            stocks = {symbol: align(grid, stored.get(symbol, [])) for symbol in symbols}
            for case in (case for symbol in symbols for case in by_symbol[symbol]):
                stock = stocks[case.symbol]
                entry = grid.entry_index(case.case_at)
                if entry is None:
                    measured = [HorizonResult(horizon, Status.NOT_MATURED) for horizon in HORIZONS]
                else:
                    measured = measure_case(grid, stock, benchmark, entry, settled)
                results.append((case, measured))
                for result in measured:
                    if result.measure is not None:
                        outcomes.append(
                            Outcome(
                                trigger=measured_trigger.trigger,
                                rule_version=measured_trigger.rule_version,
                                symbol=case.symbol,
                                day=case.day,
                                horizon=result.horizon,
                                case_at=case.case_at,
                                hit_at=case.hit_at,
                                live=case.live,
                                kind=case.kind,
                                **result.measure.model_dump(),
                            )
                        )
    return results, outcomes


async def measure_rest_of_day(
    session_factory: async_sessionmaker[AsyncSession], calendar: TradingCalendar, cases: list[Case]
) -> dict[tuple[str, date], float]:
    """The rest-of-day excess of each case that has one, by stock and day."""
    by_day: dict[date, list[Case]] = {}
    for case in cases:
        by_day.setdefault(case.day, []).append(case)
    found: dict[tuple[str, date], float] = {}
    async with session_factory() as session:
        readings = IntradayRepository(session)
        for day, of_day in sorted(by_day.items()):
            marks = session_marks(calendar, day)
            if not marks:
                continue
            last = marks[-1]
            firsts = {
                case.symbol: first
                for case in of_day
                if (first := next((mark for mark in marks[:-1] if mark > case.case_at), None)) is not None
            }
            wanted = {last, *firsts.values()}
            prices = await readings.prices_at([*firsts, BENCHMARK], wanted) if firsts else {}
            for symbol, first in firsts.items():
                keys = ((symbol, first), (symbol, last), (BENCHMARK, first), (BENCHMARK, last))
                if all(key in prices for key in keys):
                    excess = rest_of_day_excess(*(prices[key] for key in keys))
                    if excess is not None:
                        found[symbol, day] = excess
    return found


def track_records(
    results: list[tuple[Case, list[HorizonResult]]],
    rest_of_day: dict[tuple[str, date], float],
    computed_at: datetime,
    measured_trigger: MeasuredTrigger,
) -> list[TrackRecord]:
    """One row per kind and horizon, a kind without cases included."""
    records = []
    for kind in measured_trigger.kinds:
        of_kind = [(case, measured) for case, measured in results if case.kind == kind]
        live = sum(case.live for case, _ in of_kind)
        rest = summarize_rest_of_day(
            [rest_of_day[case.symbol, case.day] for case, _ in of_kind if (case.symbol, case.day) in rest_of_day]
        )
        for index, horizon in enumerate(HORIZONS):
            summary = summarize([measured[index] for _, measured in of_kind])
            records.append(
                TrackRecord(
                    trigger=measured_trigger.trigger,
                    rule_version=measured_trigger.rule_version,
                    kind=kind,
                    horizon=horizon,
                    computed_at=computed_at,
                    cases=len(of_kind),
                    live_cases=live,
                    rest_of_day_cases=rest.cases,
                    rest_of_day_median_excess=rest.median_excess,
                    rest_of_day_share_beating=rest.share_beating,
                    **summary.model_dump(),
                )
            )
    return records


async def refresh_outcomes(
    session_factory: async_sessionmaker[AsyncSession],
    calendar: TradingCalendar,
    clock: Clock,
    measured_trigger: MeasuredTrigger,
) -> list[TrackRecord]:
    """Measure the Trigger's current rule version and replace its stored Outcomes and Track records."""
    now = clock.now()
    cases, held_back = await discover_cases(session_factory, now, measured_trigger)
    results, outcomes = await measure_cases(session_factory, calendar, now, cases, measured_trigger)
    rest = await measure_rest_of_day(session_factory, calendar, cases) if measured_trigger.rest_of_day else {}
    records = track_records(results, rest, now, measured_trigger)
    async with session_factory() as session:
        repo = TrackRecordRepository(session)
        await repo.replace_outcomes(measured_trigger.trigger, measured_trigger.rule_version, outcomes)
        await repo.upsert(records)
        await session.commit()
    logger.info(
        "outcomes for %s v%s: %d cases (%d live, %d held back for an Alert that may still post); Outcomes %s",
        measured_trigger.trigger,
        measured_trigger.rule_version,
        len(cases),
        sum(case.live for case in cases),
        held_back,
        {f"{record.kind} {record.horizon}d".strip(): record.outcomes for record in records},
    )
    for record in records:
        if record.unpriced or record.split_excluded:
            logger.warning(
                "%s %dd: %d matured cases could not be priced, %d excluded for a suspected split in unadjusted bars",
                record.kind or record.trigger,
                record.horizon,
                record.unpriced,
                record.split_excluded,
            )
    return records


async def _run(dsn: str, volume: VolumeSurgeSettings) -> None:
    engine = build_engine(dsn)
    try:
        session_factory, calendar = build_session_factory(engine), ExchangeCalendar()
        for measured_trigger in measured_triggers(calendar, volume):
            await refresh_outcomes(session_factory, calendar, SystemClock(), measured_trigger)
    finally:
        await engine.dispose()


def main() -> int:
    """Exit 0 on success (including no cases), 1 when the job fails, 2 on bad configuration."""
    configure_logging("track-record")
    dsn = os.environ.get(DSN_VARIABLE)
    if not dsn:
        print(f"{DSN_VARIABLE} is not set", file=sys.stderr)
        return 2
    try:
        asyncio.run(_run(dsn, VolumeSurgeSettings.of(VolumeSurgeVariables())))
    except Exception:
        logger.exception("the Outcomes and Track record run failed")
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
