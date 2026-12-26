"""The graphs of an Alert and a Report, read as of its time and drawn off the event loop.

A graph never stops a post: one that cannot be read or drawn, or is not ready within
GRAPH_SECONDS, is logged, counted and replaced by a line saying so.
"""

import asyncio
import logging
from collections.abc import Awaitable, Callable, Sequence
from datetime import date, datetime, timedelta
from functools import partial

from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from rs_analysis.outcomes import BIG_MOVE, SIZE_BIN, big_share
from rs_analysis.popularity import MentionsGraph, chart_start, mentions_graph
from rs_analysis.price import LOOKBACK, Gap
from rs_analysis.report import AVERAGE_LEAD, CandleGraph, candle_graph
from rs_analysis.row_graphs import (
    ChangeGraph,
    RecentGraph,
    change_graph,
    recent_graph,
    recent_start,
)
from rs_analysis.volume_graph import (
    GraphSession,
    SessionsGraph,
    TodayGraph,
    graph_days,
    graph_session,
    sessions_graph,
    split_shown,
    usual_volume,
)
from rs_bot.chart import (
    draw_candle_graph,
    draw_change_graph,
    draw_mentions_graph,
    draw_recent_graph,
    draw_sessions_graph,
    draw_sizes_graph,
    draw_today_graph,
)
from rs_bot.hits import past_surge_days
from rs_bot.layout import (
    GRAPH_FAILED,
    GRAPH_LATE,
    ROW_GRAPH_FAILED,
    ROW_GRAPH_LATE,
    PostImage,
    dollars,
    short_shares,
)
from rs_bot.render import clip, day_text, eastern_time, measured_after, note_record
from rs_domain import (
    BENCHMARK,
    POPULARITY_SURGE,
    IntradayReading,
    StoredDailyBar,
    TrackRecord,
    TradingCalendar,
    eastern_day,
)
from rs_query import (
    bars_with_benchmark,
    daily_bars_as_of,
    daily_mentions,
    intraday_readings,
    popularity_window,
    readings_begin,
)

logger = logging.getLogger(__name__)

# The longest an Alert waits for its graphs.
GRAPH_SECONDS = 10.0
# The past surges the Activity row's graph draws, the latest with stored readings.
PAST_SURGES = 2
RECENT_FILE = "recent.png"
SESSIONS_FILE = "sessions.png"
CHANGE_FILE = "change.png"
NO_READINGS = "The graph is unavailable: no 15-minute readings are stored for this stock."
# The lines of a Track record row with no graph. Short: a `/report` has little room to spare.
TOO_FEW_SIZES = "No graph: too few cases."
SIZES_NOT_MEASURED = "Graph not measured yet."
# Discord's limit on an image's text description.
MAX_DESCRIPTION = 1024


async def mention_history(
    session: AsyncSession, symbol: str, as_of: datetime, *, lead: timedelta = timedelta()
) -> tuple[date, dict[date, int], tuple[StoredDailyBar, ...], tuple[StoredDailyBar, ...]]:
    """The last day of a graph as of `as_of`, each polled day's mentions over the three months
    ending then, and the stock's bars and SPY's over them and `lead` before them."""
    last = eastern_day(as_of)
    first = chart_start(last)
    highs = await daily_mentions(session, symbol, first, as_of)
    stock = await daily_bars_as_of(session, symbol, as_of, since=first - lead)
    benchmark = await daily_bars_as_of(session, BENCHMARK, as_of, since=first - lead)
    return last, highs, stock, benchmark


async def _shown(
    draw: Callable[[], Awaitable[PostImage | str]],
    failed: Callable[[], None],
    *,
    broken: str = GRAPH_FAILED,
    late: str = GRAPH_LATE,
) -> PostImage | str:
    """What `draw` made, or the line saying why there is no image: its own, or that it failed
    or was not ready within GRAPH_SECONDS. `failed` logs and counts that, and is called while
    the exception is handled. A post's graphs are started together, so together they are
    waited for at most GRAPH_SECONDS."""
    # A late drawing cannot be stopped: its thread finishes, and the next drawing waits for it.
    deadline = asyncio.timeout(GRAPH_SECONDS)
    try:
        async with deadline:
            return await draw()
    except Exception:
        failed()
        return late if deadline.expired() else broken


def _image(filename: str, data: bytes, description: str) -> PostImage:
    return PostImage(filename, data, clip(description, MAX_DESCRIPTION))


def _alert_graph_failed(symbol: str, filename: str, counters: dict[str, int]) -> None:
    """Log and count one graph of an Alert or a reply; call while handling the exception."""
    counters["graph_failures_total"] += 1
    logger.exception("could not show the graph of the Alert or reply on %s: %s", symbol, filename)


async def sizes_graph(
    records: Sequence[TrackRecord], *, filename: str, failed: Callable[[], None]
) -> PostImage | str | None:
    """The graph of the Track record row showing `records`, one kind's rows, or the line
    saying why it is missing. None with no record, where the row has no figures either."""
    record = note_record(records)
    if record is None:
        return None
    if record.too_few_move_sizes:
        return TOO_FEW_SIZES
    cases, ordinary = record.case_sizes, record.ordinary_sizes
    if cases is None or ordinary is None:
        return SIZES_NOT_MEASURED
    count = record.sized_outcomes
    measured = eastern_day(record.computed_at)

    async def draw() -> PostImage:
        image = await asyncio.to_thread(draw_sizes_graph, cases, ordinary, count, record.horizon, measured)
        return _image(filename, image, _sizes_description(cases, ordinary, count, record.horizon, measured))

    return await _shown(draw, failed, broken=ROW_GRAPH_FAILED, late=ROW_GRAPH_LATE)


def _sizes_description(
    cases: tuple[float, ...], ordinary: tuple[float, ...], count: int, horizon: int, measured: date
) -> str:
    last = len(cases) - 1
    bins = [
        f"{n * SIZE_BIN:g}x{' and more' if n == last else f' to {(n + 1) * SIZE_BIN:g}x'}: "
        f"{share:.0%} and {usual:.0%}"
        for n, (share, usual) in enumerate(zip(cases, ordinary, strict=True))
    ]
    return (
        f"Size of the {horizon}-day move in typical moves, measured {day_text(measured)}: {count:,} past cases "
        f"against the same stocks on ordinary days. {BIG_MOVE:g}x or more: {big_share(cases):.0%} and "
        f"{big_share(ordinary):.0%}. By size, cases and ordinary: {'; '.join(bins)}."
    )


def alert_sizes_graph(
    records: Sequence[TrackRecord], symbol: str, polled_at: datetime, *, counters: dict[str, int]
) -> Awaitable[PostImage | str | None]:
    """The graph of an Alert's Track record row. Like the row, it shows nothing measured
    after `polled_at`."""
    if measured_after(records, polled_at):
        records = ()
    return sizes_graph(records, filename="sizes.png", failed=partial(_alert_graph_failed, symbol, "sizes.png", counters))


async def popularity_graphs(
    session_factory: async_sessionmaker[AsyncSession],
    symbol: str,
    polled_at: datetime,
    calendar: TradingCalendar,
    *,
    counters: dict[str, int],
) -> tuple[PostImage | str, PostImage | str, PostImage | str]:
    """A Popularity Alert's main graph, its Activity row's and its Price response row's, each
    or the line saying why it is missing. Nothing newer than `polled_at` is read."""

    async def main() -> PostImage:
        async with session_factory() as session:
            graph = mentions_graph(*await mention_history(session, symbol, polled_at))
        # A late drawing cannot be stopped: its thread finishes, and the next drawing waits for it.
        image = await asyncio.to_thread(draw_mentions_graph, symbol, graph)
        return _image("mentions.png", image, _description(symbol, graph))

    return await asyncio.gather(
        _shown(main, partial(_alert_graph_failed, symbol, "mentions.png", counters)),
        recent_row_graph(session_factory, symbol, polled_at, calendar, failed=partial(_alert_graph_failed, symbol, RECENT_FILE, counters)),
        change_row_graph(session_factory, symbol, polled_at, failed=partial(_alert_graph_failed, symbol, CHANGE_FILE, counters)),
    )


async def recent_row_graph(
    session_factory: async_sessionmaker[AsyncSession],
    symbol: str,
    as_of: datetime,
    calendar: TradingCalendar,
    *,
    failed: Callable[[], None],
) -> PostImage | str:
    """The graph of a row on discussion: mentions above price over the last days."""

    async def draw() -> PostImage:
        day = eastern_day(as_of)
        since = recent_start(as_of)
        async with session_factory() as session:
            # The window ends before its end, and a poll of `as_of` itself counts.
            polls, listed = await popularity_window(session, symbol, since, as_of + timedelta(microseconds=1))
            readings = await _readings(session, calendar, symbol, as_of, eastern_day(since), day)
            # Ten days before the graph hold the session before its first one.
            stock = await daily_bars_as_of(session, symbol, as_of, since=eastern_day(since) - timedelta(days=10))
        graph = recent_graph(as_of, polls, listed, readings, stock, calendar)
        image = await asyncio.to_thread(draw_recent_graph, symbol, graph)
        return _image(RECENT_FILE, image, _recent_description(symbol, graph))

    return await _shown(draw, failed, broken=ROW_GRAPH_FAILED, late=ROW_GRAPH_LATE)


async def change_row_graph(
    session_factory: async_sessionmaker[AsyncSession],
    symbol: str,
    as_of: datetime,
    *,
    failed: Callable[[], None],
) -> PostImage | str:
    """The graph of a row on the price: its change over three months beside SPY's."""

    async def draw() -> PostImage:
        day = eastern_day(as_of)
        async with session_factory() as session:
            stock = await daily_bars_as_of(session, symbol, as_of, since=chart_start(day))
            benchmark = await daily_bars_as_of(session, BENCHMARK, as_of, since=chart_start(day))
        graph = change_graph(day, stock, benchmark, is_benchmark=symbol == BENCHMARK)
        image = await asyncio.to_thread(draw_change_graph, symbol, graph)
        return _image(CHANGE_FILE, image, _change_description(symbol, graph))

    return await _shown(draw, failed, broken=ROW_GRAPH_FAILED, late=ROW_GRAPH_LATE)


def _recent_description(symbol: str, graph: RecentGraph) -> str:
    said = [f"{symbol}, {day_text(graph.days[0])} to {day_text(graph.days[-1])}."]
    polled = [count for _, count in graph.mentions if count is not None]
    if polled:
        said.append(f"Above: mentions every 30 minutes, latest {polled[-1]:,}, highest {max(polled):,}.")
    else:
        said.append("Above: mentions every 30 minutes, none stored.")
    if len(polled) < len(graph.mentions):
        said.append(f"Polls with no data: {len(graph.mentions) - len(polled)}.")
    steps = [step for session in graph.sessions for step in session.steps[: session.due]]
    prices = [step.price for step in steps if step.price is not None]
    if graph.no_readings:
        said.append("Below: no price line, no 15-minute readings are stored.")
    elif graph.suspected_split:
        said.append("Below: no price line, the stored data holds a suspected split.")
    elif prices:
        said.append(
            f"Below: price every 15 minutes between {dollars(min(prices))} and {dollars(max(prices))}, "
            f"latest {dollars(prices[-1])}."
        )
        if len(prices) < len(steps):
            said.append(f"Readings with no data: {len(steps) - len(prices)}.")
    else:
        said.append("Below: no price to show.")
    said.append("Market hours are shaded.")
    return " ".join(said)


def _change_description(symbol: str, graph: ChangeGraph) -> str:
    if graph.suspected_split:
        return f"{symbol}: no price line, the stored prices hold a suspected split."
    if graph.since is None:
        return f"{symbol}: no daily bars stored."
    said = [f"Change from the close of {day_text(graph.since)}."]
    lines = [(symbol, graph.stock)]
    if graph.benchmark is not None:
        lines.append((BENCHMARK, graph.benchmark))
    for name, line in lines:
        known = [(day, value) for day, value in line if value is not None]
        if known:
            said.append(f"{name}: latest {known[-1][1]:+.1%} on {day_text(known[-1][0])}.")
        else:
            said.append(f"{name}: no daily bars to compare with.")
    if graph.benchmark is None:
        said.append(f"{BENCHMARK} is the benchmark, so there is nothing to compare it with.")
    missing = sum(day >= graph.since and value is None for day, value in graph.stock)
    if missing:
        said.append(f"Sessions without a bar: {missing}.")
    return " ".join(said)


async def report_graph(
    session_factory: async_sessionmaker[AsyncSession],
    symbol: str,
    as_of: datetime,
    *,
    failed: Callable[[], None],
) -> PostImage | str:
    """A Report's main graph, or the line saying why it is missing. Nothing newer than `as_of`
    is read."""

    async def draw() -> PostImage:
        async with session_factory() as session:
            graph = candle_graph(*await mention_history(session, symbol, as_of, lead=AVERAGE_LEAD))
        # Drawn with the session closed: drawings queue for each other.
        image = await asyncio.to_thread(draw_candle_graph, symbol, graph)
        return _image("report.png", image, _candle_description(symbol, graph))

    return await _shown(draw, failed)


def _candle_description(symbol: str, graph: CandleGraph) -> str:
    """What a Report's image shows, for a reader who cannot see it."""
    said = [f"{symbol}, three months to {day_text(graph.days[-1].day)}."]
    candles = graph.bars
    if graph.suspected_split:
        said.append("Top: no price candles, the stored prices hold a suspected split.")
    elif candles:
        latest = candles[-1]
        said.append(
            f"Top: daily candles between {dollars(min(c.low for c in candles))} and "
            f"{dollars(max(c.high for c in candles))}, latest close {dollars(latest.close)} on {day_text(latest.day)}."
        )
        average = next((value for _, value in reversed(graph.average) if value is not None), None)
        if average is not None:
            said.append(f"Latest 20-day average: {dollars(average)}.")
    else:
        said.append("Top: no daily bars stored.")
    if candles:
        said.append(f"Middle: daily volume, latest {candles[-1].volume:,} shares.")
    else:
        said.append("Middle: no daily volume stored.")
    polled = [(entry.day, entry.mentions) for entry in graph.days if entry.mentions is not None]
    if polled:
        day, count = polled[-1]
        said.append(f"Bottom: mentions per day, latest {count:,} on {day_text(day)}.")
    else:
        said.append("Bottom: mentions per day, none stored.")
    missing = sum(candle is None for _, candle in graph.candles)
    if missing:
        said.append(f"Sessions without a bar: {missing}.")
    if len(polled) < len(graph.days):
        said.append(f"Days with no data: {len(graph.days) - len(polled)}.")
    return " ".join(said)


async def volume_graphs(
    session_factory: async_sessionmaker[AsyncSession],
    symbol: str,
    polled_at: datetime,
    calendar: TradingCalendar,
    *,
    counters: dict[str, int],
) -> tuple[PostImage | str, PostImage | str, PostImage | str]:
    """A Volume surge Alert's main graph, its Activity row's and its Price response row's, each
    or the line saying why it is missing. Nothing newer than `polled_at` is read."""
    day = eastern_day(polled_at)

    async def activity() -> PostImage | str:
        async with session_factory() as session:
            today = await _readings(session, calendar, symbol, polled_at, day, day)
            if not today:
                return NO_READINGS
            against = await _readings(session, calendar, BENCHMARK, polled_at, day, day)
            stock, benchmark = await bars_with_benchmark(session, symbol, polled_at, lookback=LOOKBACK)
            surges: list[GraphSession] = []
            begins = await readings_begin(session, polled_at)
            for past in await past_surge_days(session, symbol, polled_at):
                # SPY is read at every poll, so its first reading is where the readings begin.
                if len(surges) == PAST_SURGES or (begins is not None and past < eastern_day(begins)):
                    break
                readings = await _readings(session, calendar, symbol, polled_at, past, past)
                # Shares counted before a split would be drawn on another scale than today's.
                if split_shown(readings, stock, calendar, past, day):
                    continue
                drawn = graph_session(past, readings, calendar, polled_at)
                if any(step.total is not None for step in drawn.steps):
                    surges.append(drawn)
        graph = TodayGraph(
            today=graph_session(day, today, calendar, polled_at),
            benchmark=graph_session(day, against, calendar, polled_at),
            usual=usual_volume(stock, benchmark, day),
            surges=tuple(reversed(surges)),
        )
        image = await asyncio.to_thread(draw_today_graph, symbol, graph)
        return _image("today.png", image, _today_description(symbol, graph))

    return await asyncio.gather(
        _shown(
            partial(_draw_sessions, session_factory, symbol, polled_at, calendar),
            partial(_alert_graph_failed, symbol, SESSIONS_FILE, counters),
        ),
        _shown(activity, partial(_alert_graph_failed, symbol, "today.png", counters)),
        change_row_graph(session_factory, symbol, polled_at, failed=partial(_alert_graph_failed, symbol, CHANGE_FILE, counters)),
    )


async def _draw_sessions(
    session_factory: async_sessionmaker[AsyncSession], symbol: str, polled_at: datetime, calendar: TradingCalendar
) -> PostImage | str:
    """The last five sessions up to `polled_at`, or the line saying there are no readings."""
    day = eastern_day(polled_at)
    days = graph_days(calendar, day)
    async with session_factory() as session:
        readings = await _readings(session, calendar, symbol, polled_at, days[0], day)
        if not readings:
            return NO_READINGS
        stock, benchmark = await bars_with_benchmark(session, symbol, polled_at, lookback=LOOKBACK)
    graph = sessions_graph(days, readings, stock, benchmark, calendar, polled_at)
    assert graph is not None  # None only with no reading
    image = await asyncio.to_thread(draw_sessions_graph, symbol, graph)
    return _image(SESSIONS_FILE, image, _sessions_description(symbol, graph))


async def reply_graph(
    session_factory: async_sessionmaker[AsyncSession],
    trigger: str,
    symbol: str,
    polled_at: datetime,
    calendar: TradingCalendar,
    *,
    counters: dict[str, int],
) -> PostImage | str:
    """The graph of a reply's row, of its own Trigger's measure, or the line saying why it is
    missing. Nothing newer than `polled_at` is read."""
    if trigger == POPULARITY_SURGE:
        failed = partial(_alert_graph_failed, symbol, RECENT_FILE, counters)
        return await recent_row_graph(session_factory, symbol, polled_at, calendar, failed=failed)
    failed = partial(_alert_graph_failed, symbol, SESSIONS_FILE, counters)
    draw = partial(_draw_sessions, session_factory, symbol, polled_at, calendar)
    return await _shown(draw, failed, broken=ROW_GRAPH_FAILED, late=ROW_GRAPH_LATE)


async def _readings(
    session: AsyncSession,
    calendar: TradingCalendar,
    symbol: str,
    as_of: datetime,
    first: date,
    last: date,
) -> tuple[IntradayReading, ...]:
    found = await intraday_readings(session, calendar, symbol, as_of, first, last)
    return () if found is None else tuple(r for r in found.readings if r.polled_at <= as_of)


def _sessions_description(symbol: str, graph: SessionsGraph) -> str:
    sessions = graph.sessions
    said = [
        f"{symbol}, sessions from {day_text(sessions[0].day)} to {day_text(sessions[-1].day)} "
        "in 15-minute steps."
    ]
    prices = [step.price for session in sessions for step in session.steps if step.price is not None]
    if graph.suspected_split:
        said.append("Above: no price line, the stored data holds a suspected split.")
    else:
        said.append(
            f"Above: price between {dollars(min(prices))} and {dollars(max(prices))}, latest {dollars(prices[-1])}."
        )
    traded = [step.traded for session in sessions for step in session.steps if step.traded is not None]
    latest = sessions[-1].steps[sessions[-1].due - 1]
    if latest.traded is not None:
        step = f"latest {short_shares(latest.traded)} in the 15 minutes to {eastern_time(latest.mark)}"
        if latest.typical is not None:
            step += f", a typical day {short_shares(latest.typical)}"
        said.append(f"Below: shares traded per 15 minutes, {step}.")
    else:
        said.append("Below: shares traded per 15 minutes.")
    missing = sum(session.due for session in sessions) - len(traded)
    if missing:
        said.append(f"Steps with no data: {missing}.")
    if graph.no_typical is not None:
        said.append("No typical day is shown.")
    return " ".join(said)


def _today_description(symbol: str, graph: TodayGraph) -> str:
    today = graph.today
    said = [f"{symbol}, {day_text(today.day)}."]
    totals = [step for step in today.steps[: today.due] if step.total is not None]
    if totals:
        latest = totals[-1]
        assert latest.total is not None
        said.append(f"Above: shares traded so far, {short_shares(latest.total)} by {eastern_time(latest.mark)}")
    else:
        said.append("Above: shares traded so far, none with data")
    if isinstance(graph.usual, Gap):
        said.append("with no usual range.")
    else:
        said.append(
            f"against a usual full day of {short_shares(graph.usual.low)} to {short_shares(graph.usual.high)}."
        )
    if graph.surges:
        said.append(f"Past surges drawn: {' and '.join(day_text(surge.day) for surge in graph.surges)}.")
    else:
        said.append("No past surge to draw.")
    changes = []
    for name, session in ((symbol, today), (BENCHMARK, graph.benchmark)):
        moved = [step.change for step in session.steps if step.change is not None]
        changes.append(f"{name} {moved[-1]:+.1%}" if moved else f"{name} not known")
    said.append(f"Below: price change today, latest {', '.join(changes)}.")
    return " ".join(said)


def _description(symbol: str, graph: MentionsGraph) -> str:
    """What the image shows, for a reader who cannot see it."""
    data = graph.data
    said = [f"{symbol}, three months to {day_text(data.days[-1].day)}."]
    polled = data.polled
    if polled:
        day, count = polled[-1]
        said.append(f"Above: mentions per day, each day's highest reading, latest {count:,} on {day_text(day)}.")
    else:
        said.append("Above: mentions per day, none stored.")
    if len(polled) < len(data.days):
        said.append(f"Days with no data: {len(data.days) - len(polled)}.")
    if graph.usual is None:
        said.append("No usual range: too little history.")
    else:
        said.append(f"Usual range: {graph.usual.low:,.0f} to {graph.usual.high:,.0f}.")
    closes = data.priced
    if graph.suspected_split:
        said.append("Below: no price line, the stored prices hold a suspected split.")
    elif closes:
        day, close = closes[-1]
        lowest, highest = min(c for _, c in closes), max(c for _, c in closes)
        said.append(
            f"Below: closing price between {dollars(lowest)} and {dollars(highest)}, "
            f"latest {dollars(close)} on {day_text(day)}."
        )
    else:
        said.append("Below: no closing prices stored.")
    return " ".join(said)
