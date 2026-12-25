"""An Alert's graphs, read as of its poll and drawn off the event loop.

A graph never stops an Alert: one that cannot be read or drawn, or is not ready within
GRAPH_SECONDS, is logged, counted and replaced by a line saying so.
"""

import asyncio
import logging
from collections.abc import Awaitable, Callable
from datetime import date, datetime

from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from rs_analysis.popularity import MentionsGraph, mentions_graph
from rs_analysis.price import LOOKBACK, Gap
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
from rs_bot.chart import draw_mentions_graph, draw_sessions_graph, draw_today_graph
from rs_bot.layout import GRAPH_FAILED, GRAPH_LATE, PostImage, dollars, short_shares
from rs_bot.render import clip, day_text, eastern_time
from rs_bot.report import mention_history, past_surge_days
from rs_domain import BENCHMARK, IntradayReading, TradingCalendar, eastern_day
from rs_query import bars_with_benchmark, intraday_readings, readings_begin

logger = logging.getLogger(__name__)

# The longest an Alert waits for its graphs.
GRAPH_SECONDS = 10.0
# The past surges the Activity row's graph draws, the latest with stored readings.
PAST_SURGES = 2
NO_READINGS = "The graph is unavailable: no 15-minute readings are stored for this stock."
# Discord's limit on an image's text description.
MAX_DESCRIPTION = 1024


async def _shown(
    symbol: str,
    filename: str,
    draw: Callable[[], Awaitable[tuple[bytes, str] | str]],
    counters: dict[str, int],
) -> PostImage | str:
    """The image `draw` answers with and its description, or the line saying why there is
    none. A post's graphs are started together, so together they are waited for at most
    GRAPH_SECONDS."""
    # A late drawing cannot be stopped: its thread finishes, and the next drawing waits for it.
    deadline = asyncio.timeout(GRAPH_SECONDS)
    try:
        async with deadline:
            drawn = await draw()
        if isinstance(drawn, str):
            return drawn
        image, description = drawn
        return PostImage(filename, image, clip(description, MAX_DESCRIPTION))
    except Exception:
        counters["graph_failures_total"] += 1
        logger.exception("could not show the graph of the Alert on %s: %s", symbol, filename)
        return GRAPH_LATE if deadline.expired() else GRAPH_FAILED


async def popularity_graph(
    session_factory: async_sessionmaker[AsyncSession],
    symbol: str,
    polled_at: datetime,
    *,
    counters: dict[str, int],
) -> PostImage | str:
    """A Popularity Alert's main graph, or the line saying why it is missing. Nothing newer
    than `polled_at` is read."""

    async def draw() -> tuple[bytes, str]:
        async with session_factory() as session:
            graph = mentions_graph(*await mention_history(session, symbol, polled_at))
        return await asyncio.to_thread(draw_mentions_graph, symbol, graph), _description(symbol, graph)

    return await _shown(symbol, "mentions.png", draw, counters)


async def volume_graphs(
    session_factory: async_sessionmaker[AsyncSession],
    symbol: str,
    polled_at: datetime,
    calendar: TradingCalendar,
    *,
    counters: dict[str, int],
) -> tuple[PostImage | str, PostImage | str]:
    """A Volume surge Alert's main graph and its Activity row's, each or the line saying why
    it is missing. Nothing newer than `polled_at` is read."""
    day = eastern_day(polled_at)

    async def main() -> tuple[bytes, str] | str:
        days = graph_days(calendar, day)
        async with session_factory() as session:
            readings = await _readings(session, calendar, symbol, polled_at, days[0], day)
            if not readings:
                return NO_READINGS
            stock, benchmark = await bars_with_benchmark(session, symbol, polled_at, lookback=LOOKBACK)
        graph = sessions_graph(days, readings, stock, benchmark, calendar, polled_at)
        assert graph is not None  # None only with no reading
        return await asyncio.to_thread(draw_sessions_graph, symbol, graph), _sessions_description(symbol, graph)

    async def activity() -> tuple[bytes, str] | str:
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
        return await asyncio.to_thread(draw_today_graph, symbol, graph), _today_description(symbol, graph)

    return await asyncio.gather(
        _shown(symbol, "sessions.png", main, counters),
        _shown(symbol, "today.png", activity, counters),
    )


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
