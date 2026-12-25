"""The graphs of an Alert and a Report, read as of its time and drawn off the event loop.

A graph never stops a post: one that cannot be read or drawn, or is not ready within
GRAPH_SECONDS, is logged, counted and replaced by a line saying so.
"""

import asyncio
import logging
from collections.abc import Awaitable, Callable
from datetime import date, datetime, timedelta

from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from rs_analysis.popularity import MentionsGraph, chart_start, mentions_graph
from rs_analysis.report import AVERAGE_LEAD, CandleGraph, candle_graph
from rs_bot.chart import draw_candle_graph, draw_mentions_graph
from rs_bot.layout import GRAPH_FAILED, GRAPH_LATE, PostImage, dollars
from rs_bot.render import clip, day_text
from rs_domain import BENCHMARK, StoredDailyBar, eastern_day
from rs_query import daily_bars_as_of, daily_mentions

logger = logging.getLogger(__name__)

# The longest an Alert waits for its graphs.
GRAPH_SECONDS = 10.0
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
    draw: Callable[[], Awaitable[PostImage]], failed: Callable[[], None]
) -> PostImage | str:
    """What `draw` made within GRAPH_SECONDS, or the line saying why there is none; `failed`
    logs and counts it, and is called while the exception is handled."""
    deadline = asyncio.timeout(GRAPH_SECONDS)
    try:
        async with deadline:
            return await draw()
    except Exception:
        failed()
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

    async def draw() -> PostImage:
        async with session_factory() as session:
            graph = mentions_graph(*await mention_history(session, symbol, polled_at))
        # A late drawing cannot be stopped: its thread finishes, and the next drawing waits for it.
        image = await asyncio.to_thread(draw_mentions_graph, symbol, graph)
        return PostImage("mentions.png", image, _description(symbol, graph))

    def failed() -> None:
        counters["graph_failures_total"] += 1
        logger.exception("could not show the graph of the Alert on %s", symbol)

    return await _shown(draw, failed)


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
        return PostImage("report.png", image, _candle_description(symbol, graph))

    return await _shown(draw, failed)


def _candle_description(symbol: str, graph: CandleGraph) -> str:
    """What a Report's image shows, for a reader who cannot see it."""
    said = [f"{symbol}, three months to {day_text(graph.days[-1].day)}."]
    candles = [candle for _, candle in graph.candles if candle is not None]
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
    return clip(" ".join(said), MAX_DESCRIPTION)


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
    return clip(" ".join(said), MAX_DESCRIPTION)
