"""The Report: one stock as of one time, built from RocketStocks' own data.

`build_report` reads nothing newer than its as-of time and answers with a finished
`Post`, which every way of sending takes as it is. Each section reads for itself, so
one that fails is logged, counted and says so while the others still show. The graphs are
read and drawn the same way (`graphs`): without one the post says it is unavailable. The past
hits of both Triggers are read once for their section, its graph and the Track records.

Price and volume each add a line on the session under way, from the latest intraday reading
at or before the as-of time: from the first mark of a session until that session's daily bar
is stored, and never on another day.

The rows can each open on a graph too, read and drawn like the main one, and each left out on
its own.

Every way of sending one goes through `send_with_fallback`, as an Alert does, so a refused
image never costs the text.
"""

import asyncio
import logging
from collections.abc import Awaitable, Callable
from dataclasses import dataclass, replace
from datetime import date, datetime, timedelta
from functools import partial

import discord
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from rs_analysis.alert_note import move_size, typical_move_before
from rs_analysis.intraday import (
    SMALL_STOCK_VOLUME_CURVE,
    STALE_AFTER,
    VOLUME_CURVE,
    price_today,
    session_elapsed,
    volume_today,
)
from rs_analysis.options import (
    NoOpenInterest,
    OptionsActivity,
    options_activity,
    strikes_graph,
)
from rs_analysis.past_hits import PastHit, announced_kinds
from rs_analysis.popularity import normal_popularity
from rs_analysis.popularity_score import baseline_window
from rs_analysis.price import (
    LOOKBACK,
    NORMAL_VOLUME_SESSIONS,
    price_reading,
    volume_reading,
)
from rs_bot.alert_facts import read_part
from rs_bot.discord_sender import report_discord_health
from rs_bot.graphs import (
    change_row_graph,
    options_graph,
    past_hits_graph,
    recent_row_graph,
    report_graph,
    sizes_graph,
)
from rs_bot.hits import trigger_history
from rs_bot.layout import PostImage
from rs_bot.render import (
    HistorySection,
    NoOptions,
    OptionsSection,
    PopularitySection,
    Post,
    PriceNow,
    PriceSection,
    ReplyFacts,
    ReportData,
    VolumeNow,
    VolumeSection,
    alert_next_earnings,
    no_reading_line,
    render_report,
)
from rs_domain import (
    BENCHMARK,
    FRESH_FOR_SESSIONS,
    POPULARITY_SURGE,
    VOLUME_SURGE,
    Alert,
    FactUnavailable,
    FetchStatus,
    IntradayReading,
    NextEarningsFact,
    OpenInterest,
    StoredDailyBar,
    TrackRecord,
    TradingCalendar,
    eastern_day,
    previous_session,
    session_marks,
    sessions_old,
)
from rs_observability import HealthTracker, notify_ops
from rs_query import (
    bars_with_benchmark,
    chain,
    daily_bars_as_of,
    evening_sessions,
    latest_popularity,
    latest_reading,
    optionable,
    polled_on_day,
    popularity_begins,
    popularity_window,
    readings_begin,
    security_name,
    settled_open_interest_as_of,
    upcoming_earnings,
)

logger = logging.getLogger(__name__)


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
                "The bot may not attach files, so Alerts, replies and Reports post without their graphs. "
                "Give its role the Attach Files permission in the Alert channel.",
                key="attach-files",
            )


async def _popularity(session: AsyncSession, symbol: str, as_of: datetime) -> PopularitySection:
    latest = await latest_popularity(session, symbol, as_of)
    if latest is None:
        return PopularitySection(None, None)
    window = await popularity_window(session, symbol, *baseline_window(eastern_day(as_of)))
    return PopularitySection(latest, normal_popularity(*window))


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


async def _price(session: AsyncSession, symbol: str, as_of: datetime, *, calendar: TradingCalendar) -> PriceSection:
    stock, benchmark = await bars_with_benchmark(session, symbol, as_of, lookback=LOOKBACK)
    is_benchmark = symbol == BENCHMARK
    today = await _today(session, symbol, as_of, calendar, stock)
    shown: PriceNow | str | None = today if isinstance(today, str) else None
    if isinstance(today, _Today):
        mark = today.reading.polled_at
        against = None if is_benchmark else await latest_reading(session, BENCHMARK, mark)
        if against is not None and against.polled_at != mark:
            against = None
        moved = price_today(today.reading, against, is_benchmark=is_benchmark)
        multiple = None
        if isinstance(moved.change, float) and isinstance(moved.benchmark_change, float):
            typical = typical_move_before(stock, benchmark, today.day)
            multiple = move_size(moved.change - moved.benchmark_change, typical)
        shown = PriceNow(today.day, today.reading, moved, today.stale, multiple)
    return PriceSection(price_reading(stock, benchmark, is_benchmark=is_benchmark), shown)


async def _volume(
    session: AsyncSession, symbol: str, as_of: datetime, *, calendar: TradingCalendar
) -> VolumeSection:
    stock, benchmark = await bars_with_benchmark(session, symbol, as_of, lookback=LOOKBACK)
    today = await _today(session, symbol, as_of, calendar, stock)
    shown: VolumeNow | str | None = today if isinstance(today, str) else None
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
        shown = VolumeNow(today.day, today.reading, traded, today.stale)
    return VolumeSection(volume_reading(stock, benchmark), shown)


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


async def _options(session: AsyncSession, symbol: str, as_of: datetime) -> OptionsSection:
    """The latest evening chain stored by `as_of`, against the sessions before it."""
    if await optionable(session, symbol, as_of) is False:
        return OptionsSection(None, NoOptions.NOT_LISTED)
    sessions = await evening_sessions(session, symbol, as_of, limit=NORMAL_VOLUME_SESSIONS + 1)
    stored = await chain(session, symbol, sessions[0].session_date) if sessions else None
    if stored is None:
        return OptionsSection(None, NoOptions.NOT_STORED)
    day, status = stored.fetch.session_date, stored.fetch.status
    if status is not FetchStatus.OK:
        return OptionsSection(day, NoOptions.EMPTY if status is FetchStatus.EMPTY else NoOptions.NOT_FETCHED)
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
    return OptionsSection(day, activity, strikes_graph(stored.contracts))


# Each Trigger and when its stored data begins, in the order a Report names them.
_FOLLOWED: tuple[tuple[str, Callable[[AsyncSession, datetime], Awaitable[datetime | None]]], ...] = (
    (POPULARITY_SURGE, popularity_begins),
    (VOLUME_SURGE, readings_begin),
)


async def _history(session: AsyncSession, symbol: str, as_of: datetime) -> HistorySection:
    hits: list[PastHit] = []
    fired_records: list[tuple[str, str, list[TrackRecord]]] = []
    for trigger, _ in _FOLLOWED:
        records, announced, found = await trigger_history(session, trigger, symbol, as_of)
        hits.extend(found)
        # A day's case has one kind, and an Alert or reply that does not time it still says its own kind fired,
        # as does one of a version older than the measured one.
        fired = {hit.kind for hit in found} | announced_kinds(trigger, announced, as_of)
        fired_records.extend((trigger, kind, rows) for kind, rows in records.items() if kind in fired)
    hits.sort(key=lambda hit: (hit.day, hit.case_at), reverse=True)
    since = {trigger: await begins(session, as_of) for trigger, begins in _FOLLOWED}
    return HistorySection(tuple(hits), since, fired_records)


async def _next_earnings(
    session: AsyncSession, symbol: str, as_of: datetime, *, calendar: TradingCalendar
) -> NextEarningsFact | FactUnavailable:
    """The next report the stored earnings calendar lists, while it is recent enough to trust."""
    found = await upcoming_earnings(session, symbol, as_of)
    if found is None:
        return FactUnavailable(reason="no earnings calendar is stored")
    age = sessions_old(found.snapshot_date, eastern_day(as_of), calendar.sessions_in_range)
    if age > FRESH_FOR_SESSIONS:
        return FactUnavailable(reason="the stored earnings calendar is out of date")
    if found.report is None:
        return FactUnavailable(reason="the stored earnings calendar lists none")
    time_of_day = found.report.time_of_day
    return NextEarningsFact(
        date=found.report.report_date,
        estimated=False,
        time_of_day=None if time_of_day is None else time_of_day.value,
    )


async def read_reply_facts(
    session_factory: async_sessionmaker[AsyncSession],
    symbol: str,
    as_of: datetime,
    *,
    calendar: TradingCalendar,
    price: bool,
    counters: dict[str, int],
) -> ReplyFacts:
    """What a reply in an Alert's thread shows of its stock, as of its own poll, read as a
    Report reads it. `price` is False when the payload holds the price, which is then not
    read. Each part reads for itself: one that fails is logged, counted and is None."""
    part = partial(read_part, session_factory, symbol, counters=counters, post="reply")

    async def read_price() -> PriceSection | None:
        return await part("price", lambda s: _price(s, symbol, as_of, calendar=calendar)) if price else None

    name, section, earnings = await asyncio.gather(
        part("company name", lambda s: security_name(s, symbol, as_of)),
        read_price(),
        part("next earnings", lambda s: _next_earnings(s, symbol, as_of, calendar=calendar)),
    )
    return ReplyFacts(name=name, price=section, earnings=earnings)


async def build_report(
    session_factory: async_sessionmaker[AsyncSession],
    symbol: str,
    as_of: datetime,
    *,
    counters: dict[str, int],
    calendar: TradingCalendar,
    thread: tuple[int, Alert] | None = None,
) -> Post:
    """`thread` is the Alert, with its id, whose thread the Report goes into. Such a Report
    repeats what was saved with the Alert, leaves out the Track records, as the Alert shows its
    own, and leaves the Alert's own day out of the past hits."""

    def failed(what: str) -> None:
        """Log and count one part that could not be read or drawn; call while handling it."""
        counters["report_part_failures_total"] += 1
        logger.exception("could not %s of the Report on %s", what, symbol)

    async def part[T](what: str, read: Callable[[AsyncSession], Awaitable[T]]) -> T | None:
        try:
            async with session_factory() as session:
                return await read(session)
        except Exception:
            failed(what)
            return None

    name = await part("read the company name", lambda s: security_name(s, symbol, as_of))
    popularity = await part("read the Popularity section", lambda s: _popularity(s, symbol, as_of))
    price = await part("read the Price section", lambda s: _price(s, symbol, as_of, calendar=calendar))
    volume = await part("read the Volume section", lambda s: _volume(s, symbol, as_of, calendar=calendar))
    options = await part("read the Options section", lambda s: _options(s, symbol, as_of))
    history = await part("read the Past hits section", lambda s: _history(s, symbol, as_of))
    if history is not None and thread is not None:
        # One Alert a day, so what the as-of day holds is the Alert's own.
        own_day = eastern_day(as_of)
        history = replace(history, hits=tuple(hit for hit in history.hits if hit.day != own_day))
    earnings: NextEarningsFact | FactUnavailable | None
    if thread is not None:
        earnings = alert_next_earnings(thread[1])
    else:
        earnings = await part("read the next earnings", lambda s: _next_earnings(s, symbol, as_of, calendar=calendar))

    async def options_row_graph() -> str | PostImage | None:
        # A stock with no activity to show keeps the row's reason, and has no graph.
        if options is None or options.session is None or not isinstance(options.found, OptionsActivity):
            return None
        return await options_graph(
            symbol, options.session, options.by_strike, failed=lambda: failed("draw the options graph")
        )

    async def past_hits_row_graph() -> str | PostImage | None:
        # The benchmark's hits are not measured, and the row says so.
        if history is None or symbol == BENCHMARK:
            return None
        return await past_hits_graph(
            session_factory, symbol, history.hits, as_of, failed=lambda: failed("draw the past hits graph")
        )

    # A thread Report shows no Track record.
    records = () if history is None or thread is not None else history.records
    # Together, so the Report waits once for all its graphs.
    graph, popularity_graph, price_graph, options_image, past_hits_image, record_graphs = await asyncio.gather(
        report_graph(session_factory, symbol, as_of, failed=lambda: failed("draw the graph")),
        recent_row_graph(
            session_factory, symbol, as_of, calendar, failed=lambda: failed("draw the Popularity graph")
        ),
        change_row_graph(session_factory, symbol, as_of, failed=lambda: failed("draw the price graph")),
        options_row_graph(),
        past_hits_row_graph(),
        asyncio.gather(
            *(
                sizes_graph(
                    rows,
                    filename=f"sizes-{'-'.join(filter(None, (trigger, kind)))}.png",
                    failed=partial(failed, "draw a Track record graph"),
                )
                for trigger, kind, rows in records
            )
        ),
    )
    if history is not None and records:
        keys = [(trigger, kind) for trigger, kind, _ in records]
        history = replace(history, graphs=dict(zip(keys, record_graphs, strict=True)))
    return render_report(
        ReportData(
            symbol=symbol,
            name=name,
            as_of=as_of,
            popularity=popularity,
            price=price,
            volume=volume,
            options=options,
            history=history,
            earnings=earnings or FactUnavailable(reason="it could not be read"),
            graph=graph,
            thread=thread,
            popularity_graph=popularity_graph,
            price_graph=price_graph,
            options_graph=options_image,
            past_hits_graph=past_hits_image,
        )
    )
