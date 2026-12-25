"""The Report: one stock as of one time, built from RocketStocks' own data.

`build_report` reads nothing newer than its as-of time and answers with a finished
`Post`, which every way of sending takes as it is. Each section reads for itself, so
one that fails is logged, counted and says so while the others still show. The chart is
read and drawn the same way: without it the text says it is unavailable. The past hits of
both Triggers are read once for their section, the chart's marks and the Track records.

Price and Volume each add a line on the session under way, from the latest intraday reading
at or before the as-of time: from the first mark of a session until that session's daily bar
is stored, and never on another day.

Every way of sending one goes through `send_with_fallback`, as an Alert does, so a refused
image never costs the text.
"""

import asyncio
import logging
from collections.abc import Awaitable, Callable
from dataclasses import dataclass
from datetime import date, datetime, timedelta
from functools import partial

import discord
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from rs_analysis.intraday import (
    SMALL_STOCK_VOLUME_CURVE,
    STALE_AFTER,
    VOLUME_CURVE,
    price_today,
    session_elapsed,
    volume_today,
)
from rs_analysis.options import NoOpenInterest, options_activity
from rs_analysis.past_hits import (
    TRACK_RECORD_KINDS,
    PastHit,
    announced_kinds,
    past_hits,
)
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
from rs_bot.discord_sender import report_discord_health
from rs_bot.render import (
    NoOptions,
    Post,
    no_options_field,
    no_reading_line,
    options_field,
    past_hits_field,
    popularity_field,
    price_field,
    price_today_line,
    render_report,
    track_record_field,
    unreadable_field,
    volume_field,
    volume_today_line,
)
from rs_domain import (
    BENCHMARK,
    POPULARITY_SURGE,
    VOLUME_SURGE,
    Announcement,
    FetchStatus,
    IntradayReading,
    OpenInterest,
    StoredDailyBar,
    TrackRecord,
    TradingCalendar,
    eastern_day,
    previous_session,
    session_marks,
)
from rs_observability import HealthTracker, notify_ops
from rs_query import (
    announcements,
    bars_with_benchmark,
    chain,
    daily_bars_as_of,
    daily_mentions,
    evening_sessions,
    latest_popularity,
    latest_reading,
    latest_track_records,
    optionable,
    polled_on_day,
    popularity_begins,
    popularity_window,
    readings_begin,
    security_name,
    settled_open_interest_as_of,
    stock_outcomes,
)

logger = logging.getLogger(__name__)

_Field = tuple[str, str]


def refused(exc: discord.HTTPException) -> bool:
    """Discord turned this message down, so nothing was posted and a smaller one may go."""
    return 400 <= exc.status < 500 and exc.status != 429


async def report_unless_refused(health: HealthTracker, exc: Exception) -> None:
    """Count a delivery's failure against Discord's health, unless Discord only refused this
    one message or channel (a deleted thread, a lost permission): reported as Discord failing,
    the next Alert would clear it and it would flap."""
    if not (isinstance(exc, discord.HTTPException) and refused(exc)):
        await report_discord_health(health, exc)


async def send_with_fallback[T](
    post: Post,
    send: Callable[[Post], Awaitable[T]],
    *,
    refusal_log: str,
    retry_on: Callable[[discord.HTTPException], bool] = refused,
) -> tuple[T, discord.HTTPException | None]:
    """Send `post`; if Discord fails one with an image in a way `retry_on` accepts, log
    `refusal_log` and send its text alone. Returns what `send` answered and that failure.
    By default only a refusal is retried: after any other failure the post may exist."""
    try:
        return await send(post), None
    except discord.HTTPException as exc:
        if not post.images or not retry_on(exc):
            raise
        failure = exc
    logger.warning("%s: sending the text alone", refusal_log, exc_info=failure)
    return await send(post.without_images()), failure


class AttachFilesPing:
    """One Ops ping per bot run for a missing Attach Files permission, whichever post met it."""

    def __init__(self) -> None:
        self._sent = False

    async def after(self, refusal: discord.HTTPException | None) -> None:
        """Call once a post has gone without its images, with what refused them."""
        # The text went where the image did not, so a 403 is the permission to attach.
        if isinstance(refusal, discord.Forbidden) and not self._sent:
            self._sent = True
            await notify_ops(
                "The bot may not attach files, so Alerts post without their graphs and Reports "
                "without their charts. Give its role the Attach Files permission in the Alert channel.",
                key="attach-files",
            )


async def _popularity(session: AsyncSession, symbol: str, as_of: datetime) -> _Field:
    latest = await latest_popularity(session, symbol, as_of)
    if latest is None:
        return popularity_field(None, None)
    window = await popularity_window(session, symbol, *baseline_window(eastern_day(as_of)))
    return popularity_field(latest, normal_popularity(*window))


@dataclass(frozen=True)
class _Today:
    """The stock's latest reading of the session under way at a Report's as-of time, or closed
    with its daily bar not yet stored, and where in that session it stands."""

    reading: IntradayReading
    day: date
    previous_session: date
    # The share of the session that had passed at the reading.
    elapsed: float
    # The reading is old and the market still open.
    stale: bool


async def _today(
    session: AsyncSession,
    symbol: str,
    as_of: datetime,
    calendar: TradingCalendar,
    stock: tuple[StoredDailyBar, ...],
) -> _Today | str | None:
    """The reading to show, or the line saying why a due one is missing. None when a Report has
    nothing to say: not a session day, before its first reading, or its daily bar (among
    `stock`'s) is stored."""
    day = eastern_day(as_of)
    marks = session_marks(calendar, day)
    if not marks or as_of < marks[0] or any(bar.session_date == day for bar in stock):
        return None
    reading = await latest_reading(session, symbol, as_of)
    if reading is None:
        polled = await polled_on_day(session, as_of)
        # The first poll may still be running until the second mark.
        return None if not polled and as_of < marks[1] else no_reading_line(day, polled=polled)
    opens, closes = calendar.session_open(day), calendar.session_close(day)
    return _Today(
        reading=reading,
        day=day,
        previous_session=previous_session(calendar, day),
        elapsed=session_elapsed(reading.polled_at, opens, closes),
        stale=as_of <= closes and as_of - reading.polled_at > STALE_AFTER,
    )


async def _price(
    session: AsyncSession, symbol: str, as_of: datetime, *, calendar: TradingCalendar
) -> _Field:
    stock, benchmark = await bars_with_benchmark(session, symbol, as_of, lookback=LOOKBACK)
    is_benchmark = symbol == BENCHMARK
    today = await _today(session, symbol, as_of, calendar, stock)
    line = today if isinstance(today, str) else None
    if isinstance(today, _Today):
        mark = today.reading.polled_at
        against = None if is_benchmark else await latest_reading(session, BENCHMARK, mark)
        if against is not None and against.polled_at != mark:
            against = None
        moved = price_today(today.reading, against, is_benchmark=is_benchmark)
        line = price_today_line(today.day, today.reading, moved, stale=today.stale)
    return price_field(price_reading(stock, benchmark, is_benchmark=is_benchmark), line)


async def _volume(
    session: AsyncSession, symbol: str, as_of: datetime, *, calendar: TradingCalendar
) -> _Field:
    stock, benchmark = await bars_with_benchmark(session, symbol, as_of, lookback=LOOKBACK)
    today = await _today(session, symbol, as_of, calendar, stock)
    line = today if isinstance(today, str) else None
    if isinstance(today, _Today):
        traded = volume_today(
            today.reading,
            stock,
            benchmark,
            day=today.day,
            previous_session=today.previous_session,
            elapsed=today.elapsed,
            curve=VOLUME_CURVE,
            small_stock_curve=SMALL_STOCK_VOLUME_CURVE,
        )
        line = volume_today_line(today.day, today.reading, traded, stale=today.stale)
    return volume_field(volume_reading(stock, benchmark), line)


async def _session_before(session: AsyncSession, day: date, as_of: datetime) -> date | None:
    """The session before `day`, by SPY's bars as known at `as_of`; None with no recent one."""
    # Ten days hold any weekend and market closure.
    bars = await daily_bars_as_of(session, BENCHMARK, as_of, since=day - timedelta(days=10))
    return max((bar.session_date for bar in bars if bar.session_date < day), default=None)


async def _open_interest(
    session: AsyncSession, symbol: str, day: date | None, as_of: datetime
) -> tuple[OpenInterest, ...] | NoOpenInterest:
    """The open interest the morning pass settled for `day` by `as_of`, or why there is none."""
    if day is None:
        return NoOpenInterest.NO_SESSION
    settled = await settled_open_interest_as_of(session, symbol, day, as_of)
    if settled is None:
        return NoOpenInterest.NO_RECORD
    if settled.fetch.status is FetchStatus.OK:
        return settled.open_interest
    return NoOpenInterest.NO_CONTRACTS if settled.fetch.status is FetchStatus.EMPTY else NoOpenInterest.NOT_FETCHED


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
    own = await _open_interest(session, symbol, day, as_of)
    previous = await _session_before(session, day, as_of)
    activity = options_activity(
        day,
        stored.contracts,
        settled=None if isinstance(own, NoOpenInterest) else own,
        before=await _open_interest(session, symbol, previous, as_of),
        previous_session=previous,
        earlier_totals=[s.contracts_traded for s in earlier if s.contracts_traded is not None],
    )
    return options_field(day, activity)


# Each Trigger and when its stored data begins, in the order a Report names them.
_FOLLOWED: tuple[tuple[str, Callable[[AsyncSession, datetime], Awaitable[datetime | None]]], ...] = (
    (POPULARITY_SURGE, popularity_begins),
    (VOLUME_SURGE, readings_begin),
)


@dataclass(frozen=True)
class _History:
    """A stock's past hits, newest first, and what the sections using them also show."""

    hits: tuple[PastHit, ...]
    # The Trigger, kind and Track record of each kind that has fired on the stock.
    records: list[tuple[str, str, list[TrackRecord]]]
    since: dict[str, datetime | None]


async def _trigger_history(
    session: AsyncSession, trigger: str, symbol: str, as_of: datetime
) -> tuple[dict[str, list[TrackRecord]], list[Announcement], tuple[PastHit, ...]]:
    """One Trigger's Track record of each kind, the stock's posted Alerts and replies of it,
    and its past hits."""
    records = {kind: await latest_track_records(session, trigger, kind) for kind in TRACK_RECORD_KINDS[trigger]}
    # One run writes every kind and horizon.
    measured = next((rows[0] for rows in records.values() if rows), None)
    outcomes = [] if measured is None else await stock_outcomes(session, trigger, measured.rule_version, symbol)
    announced = await announcements(session, trigger, symbol)
    days = [outcome.day for outcome in outcomes] + [found.day for found in announced]
    benchmark = await daily_bars_as_of(session, BENCHMARK, as_of, since=min(days)) if days else ()
    found = past_hits(
        trigger,
        outcomes,
        announced,
        benchmark,
        # The benchmark's cases are never measured, so no measurement's version applies to its Alerts.
        measured=None if symbol == BENCHMARK else measured,
        as_of=as_of,
    )
    return records, announced, found


async def _history(session: AsyncSession, symbol: str, as_of: datetime) -> _History:
    hits: list[PastHit] = []
    fired_records: list[tuple[str, str, list[TrackRecord]]] = []
    for trigger, _ in _FOLLOWED:
        records, announced, found = await _trigger_history(session, trigger, symbol, as_of)
        hits.extend(found)
        # A day's case has one kind, and an Alert or reply that does not time it still says its own kind fired,
        # as does one of a version older than the measured one.
        fired = {hit.kind for hit in found} | announced_kinds(trigger, announced, as_of)
        fired_records.extend((trigger, kind, rows) for kind, rows in records.items() if kind in fired)
    hits.sort(key=lambda hit: (hit.day, hit.case_at), reverse=True)
    since = {trigger: await begins(session, as_of) for trigger, begins in _FOLLOWED}
    return _History(tuple(hits), fired_records, since)


async def past_surge_days(session: AsyncSession, symbol: str, as_of: datetime) -> tuple[date, ...]:
    """The days before `as_of`'s of the stock's past hits of Volume surge, newest first, as
    its Report lists them."""
    *_, hits = await _trigger_history(session, VOLUME_SURGE, symbol, as_of)
    return tuple(sorted((hit.day for hit in hits if hit.day < eastern_day(as_of)), reverse=True))


async def mention_history(
    session: AsyncSession, symbol: str, as_of: datetime
) -> tuple[date, dict[date, int], tuple[StoredDailyBar, ...], tuple[StoredDailyBar, ...]]:
    """The last day of a chart or graph as of `as_of`, and each polled day's mentions, the
    stock's bars and SPY's over the three months ending then."""
    last = eastern_day(as_of)
    first = chart_start(last)
    highs = await daily_mentions(session, symbol, first, as_of)
    stock = await daily_bars_as_of(session, symbol, as_of, since=first)
    benchmark = await daily_bars_as_of(session, BENCHMARK, as_of, since=first)
    return last, highs, stock, benchmark


async def _chart_data(
    session: AsyncSession, symbol: str, as_of: datetime, hits: tuple[PastHit, ...]
) -> ChartData:
    return chart_data(*await mention_history(session, symbol, as_of), hits)


async def build_report(
    session_factory: async_sessionmaker[AsyncSession],
    symbol: str,
    as_of: datetime,
    *,
    counters: dict[str, int],
    calendar: TradingCalendar,
    at_alert: tuple[str, str] | None = None,
    footer: str | None = None,
) -> Post:
    """`at_alert` (the price saved with an Alert) and `footer` are a thread Report's own.
    One with `at_alert` also leaves out the Track records, as the Alert shows its own, and the
    Alert's own day from the past hits."""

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
    # In the order a Report shows them.
    in_order: tuple[tuple[str, Callable[[AsyncSession, str, datetime], Awaitable[_Field]]], ...] = (
        ("Popularity", _popularity),
        ("Price", partial(_price, calendar=calendar)),
        ("Volume", partial(_volume, calendar=calendar)),
        ("Options", _options),
    )
    for title, section in in_order:
        try:
            async with session_factory() as session:
                fields.append(await section(session, symbol, as_of))
        except Exception:
            failed(f"read the {title} section")
            fields.append(unreadable_field(title))
    hits: tuple[PastHit, ...] = ()
    try:
        async with session_factory() as session:
            history = await _history(session, symbol, as_of)
        hits = history.hits
        if at_alert is not None:
            # One Alert a day, so what the as-of day holds is the Alert's own.
            hits = tuple(hit for hit in hits if hit.day != eastern_day(as_of))
        sections = [past_hits_field(hits, history.since, as_of, is_benchmark=symbol == BENCHMARK)]
        if at_alert is None:
            sections.extend(track_record_field(trigger, rows, kind) for trigger, kind, rows in history.records)
        fields.extend(sections)
    except Exception:
        failed("read the Past hits section")
        fields.append(unreadable_field("Past hits"))
        if at_alert is None:
            fields.append(unreadable_field("Track record"))
    try:
        async with session_factory() as session:
            data = await _chart_data(session, symbol, as_of, hits)
        # Drawn with the session closed: renders queue for each other.
        return await asyncio.to_thread(render_report, symbol, name, fields, chart=data, footer=footer)
    except Exception:
        failed("draw the chart")
        return render_report(symbol, name, fields, chart=None, footer=footer)
