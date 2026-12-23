"""The Report: one stock as of one time, built from RocketStocks' own data.

`build_report` reads nothing newer than its as-of time and answers with a finished
`Report`, which every way of sending takes as it is. Each section reads for itself, so
one that fails is logged, counted and says so while the others still show. The chart is
read and drawn the same way: without it the text says it is unavailable. The past surges
are read once for their section, the chart's marks and the Track record.

Every way of sending one goes through `send_with_fallback`, so a refused chart never costs
the text.
"""

import asyncio
import logging
from collections.abc import Awaitable, Callable
from dataclasses import dataclass
from datetime import date, datetime, timedelta

import discord
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from rs_analysis.options import NoOpenInterest, options_activity
from rs_analysis.popularity import (
    ChartData,
    chart_data,
    chart_start,
    normal_popularity,
)
from rs_analysis.popularity_score import baseline_window
from rs_analysis.price import (
    LOOKBACK,
    NORMAL_VOLUME_SESSIONS,
    price_reading,
    volume_reading,
)
from rs_analysis.surges import Surge, past_surges
from rs_bot.render import (
    NoOptions,
    Report,
    no_options_field,
    options_field,
    past_surges_field,
    popularity_field,
    price_field,
    render_report,
    track_record_field,
    unreadable_field,
    volume_field,
)
from rs_domain import (
    BENCHMARK,
    POPULARITY_SURGE,
    FetchStatus,
    OpenInterest,
    StoredDailyBar,
    TrackRecord,
    eastern_day,
)
from rs_query import (
    chain,
    daily_bars_as_of,
    daily_mentions,
    evening_sessions,
    latest_popularity,
    latest_track_records,
    optionable,
    popularity_begins,
    popularity_window,
    posted_alerts,
    security_name,
    settled_open_interest_as_of,
    stock_outcomes,
)

logger = logging.getLogger(__name__)

_Field = tuple[str, str]


def refused(exc: discord.HTTPException) -> bool:
    """Discord turned this message down, so nothing was posted and a smaller one may go."""
    return 400 <= exc.status < 500 and exc.status != 429


async def send_with_fallback[T](
    report: Report,
    send: Callable[[Report], Awaitable[T]],
    *,
    refusal_log: str,
    retry_on: Callable[[discord.HTTPException], bool] = refused,
) -> tuple[T, discord.HTTPException | None]:
    """Send `report`; if Discord fails one with an image in a way `retry_on` accepts, log
    `refusal_log` and send its text alone. Returns what `send` answered and that failure.
    By default only a refusal is retried: after any other failure the post may exist."""
    try:
        return await send(report), None
    except discord.HTTPException as exc:
        if report.image is None or not retry_on(exc):
            raise
        failure = exc
    logger.warning("%s: sending the text alone", refusal_log, exc_info=failure)
    return await send(report.without_chart()), failure


async def _bars(
    session: AsyncSession, symbol: str, as_of: datetime
) -> tuple[tuple[StoredDailyBar, ...], tuple[StoredDailyBar, ...]]:
    """The stock's bars and SPY's over the same span, as known at `as_of`."""
    stock = await daily_bars_as_of(session, symbol, as_of, lookback=LOOKBACK)
    if not stock:
        return (), ()
    return stock, await daily_bars_as_of(session, BENCHMARK, as_of, since=stock[0].session_date)


async def _popularity(session: AsyncSession, symbol: str, as_of: datetime) -> _Field:
    latest = await latest_popularity(session, symbol, as_of)
    if latest is None:
        return popularity_field(None, None)
    window = await popularity_window(session, symbol, *baseline_window(eastern_day(as_of)))
    return popularity_field(latest, normal_popularity(*window))


async def _price(session: AsyncSession, symbol: str, as_of: datetime) -> _Field:
    stock, benchmark = await _bars(session, symbol, as_of)
    return price_field(price_reading(stock, benchmark, is_benchmark=symbol == BENCHMARK))


async def _volume(session: AsyncSession, symbol: str, as_of: datetime) -> _Field:
    return volume_field(volume_reading(*await _bars(session, symbol, as_of)))


async def _session_before(session: AsyncSession, day: date, as_of: datetime) -> date | None:
    """The session before `day`, by SPY's bars as known at `as_of`; None with no recent one."""
    # Ten days hold any weekend and market closure.
    bars = await daily_bars_as_of(session, BENCHMARK, as_of, since=day - timedelta(days=10))
    return max((bar.session_date for bar in bars if bar.session_date < day), default=None)


async def _settled(
    session: AsyncSession, symbol: str, day: date, as_of: datetime
) -> tuple[OpenInterest, ...] | NoOpenInterest:
    """The open interest the morning pass had settled for `day` by `as_of`, or why there is none."""
    settled = await settled_open_interest_as_of(session, symbol, day, as_of)
    if settled is None:
        return NoOpenInterest.NOT_STORED
    match settled.fetch.status:
        case FetchStatus.OK:
            return settled.open_interest
        case FetchStatus.EMPTY:
            return NoOpenInterest.NO_CONTRACTS
        case FetchStatus.REJECTED | FetchStatus.FAILED:
            return NoOpenInterest.NOT_FETCHED


async def _options(session: AsyncSession, symbol: str, as_of: datetime) -> _Field:
    """The latest evening chain stored by `as_of`, against the sessions before it."""
    if await optionable(session, symbol, as_of) is False:
        return no_options_field(NoOptions.NOT_LISTED)
    sessions = await evening_sessions(session, symbol, as_of, limit=NORMAL_VOLUME_SESSIONS + 1)
    stored = await chain(session, symbol, sessions[0].session_date) if sessions else None
    if stored is None:
        return no_options_field(NoOptions.NOT_STORED)
    day, status = stored.fetch.session_date, stored.fetch.status
    if status is not FetchStatus.OK:
        return no_options_field(NoOptions.EMPTY if status is FetchStatus.EMPTY else NoOptions.NOT_FETCHED, day)
    earlier = sessions[1:]
    before = await _session_before(session, day, as_of)
    activity = options_activity(
        day,
        stored.contracts,
        settled=await _settled(session, symbol, day, as_of),
        previous_session=before,
        settled_before=(
            NoOpenInterest.UNKNOWN_SESSION if before is None else await _settled(session, symbol, before, as_of)
        ),
        earlier_totals=[s.contracts_traded for s in earlier if s.contracts_traded is not None],
    )
    return options_field(day, activity)


# In the order a Report shows them.
_SECTIONS: tuple[tuple[str, Callable[[AsyncSession, str, datetime], Awaitable[_Field]]], ...] = (
    ("Popularity", _popularity),
    ("Price", _price),
    ("Volume", _volume),
    ("Options", _options),
)


@dataclass(frozen=True)
class _History:
    """A stock's past surges, newest first, and what the sections using them also show."""

    surges: tuple[Surge, ...]
    records: list[TrackRecord]
    # A posted Alert or a measured case exists, of whatever rule version.
    fired: bool
    popularity_since: datetime | None


async def _history(session: AsyncSession, symbol: str, as_of: datetime) -> _History:
    records = await latest_track_records(session, POPULARITY_SURGE)
    measured = records[0] if records else None  # one run writes every horizon
    outcomes = (
        [] if measured is None else await stock_outcomes(session, POPULARITY_SURGE, measured.rule_version, symbol)
    )
    alerts = await posted_alerts(session, POPULARITY_SURGE, symbol)
    days = [outcome.day for outcome in outcomes] + [alert.day for alert in alerts]
    benchmark = await daily_bars_as_of(session, BENCHMARK, as_of, since=min(days)) if days else ()
    # The benchmark's cases are never measured, so no measurement's version applies to its Alerts.
    version_of = None if symbol == BENCHMARK else measured
    surges = past_surges(outcomes, alerts, benchmark, measured=version_of, as_of=as_of)
    fired = bool(surges) or any(alert.posted_at <= as_of for alert in alerts)
    return _History(surges, records, fired, await popularity_begins(session, as_of))


async def _chart_data(
    session: AsyncSession, symbol: str, as_of: datetime, surges: tuple[Surge, ...]
) -> ChartData:
    last = eastern_day(as_of)
    first = chart_start(last)
    highs = await daily_mentions(session, symbol, first, as_of)
    stock = await daily_bars_as_of(session, symbol, as_of, since=first)
    benchmark = await daily_bars_as_of(session, BENCHMARK, as_of, since=first)
    return chart_data(last, highs, stock, benchmark, surges)


async def build_report(
    session_factory: async_sessionmaker[AsyncSession],
    symbol: str,
    as_of: datetime,
    *,
    counters: dict[str, int],
    at_alert: tuple[str, str] | None = None,
    footer: str | None = None,
) -> Report:
    """`at_alert` (the price saved with an Alert) and `footer` are a thread Report's own.
    One with `at_alert` also leaves out the Track record, which the Alert shows, and the
    Alert's own day from the past surges."""

    def failed(what: str) -> None:
        """Log and count one part that could not be read or drawn; call while handling it."""
        counters["report_part_failures_total"] += 1
        logger.exception("could not %s of the Report on %s", what, symbol)

    try:
        async with session_factory() as session:
            name = await security_name(session, symbol, as_of)
    except Exception:
        failed("read the company name")
        name = None

    fields = [] if at_alert is None else [at_alert]
    for title, section in _SECTIONS:
        try:
            async with session_factory() as session:
                fields.append(await section(session, symbol, as_of))
        except Exception:
            failed(f"read the {title} section")
            fields.append(unreadable_field(title))
    surges: tuple[Surge, ...] = ()
    try:
        async with session_factory() as session:
            history = await _history(session, symbol, as_of)
        surges = history.surges
        if at_alert is not None:
            # One Alert a day, so the as-of day's case is the Alert's own.
            surges = tuple(surge for surge in surges if surge.day != eastern_day(as_of))
        sections = [
            past_surges_field(surges, history.popularity_since, as_of, is_benchmark=symbol == BENCHMARK)
        ]
        if at_alert is None and history.fired:
            sections.append(track_record_field(POPULARITY_SURGE, history.records))
        fields.extend(sections)
    except Exception:
        failed("read the Past surges section")
        fields.append(unreadable_field("Past surges"))
        if at_alert is None:
            fields.append(unreadable_field("Track record"))
    try:
        async with session_factory() as session:
            data = await _chart_data(session, symbol, as_of, surges)
        # Drawn with the session closed: renders queue for each other.
        return await asyncio.to_thread(render_report, symbol, name, fields, chart=data, footer=footer)
    except Exception:
        failed("draw the chart")
        return render_report(symbol, name, fields, chart=None, footer=footer)
