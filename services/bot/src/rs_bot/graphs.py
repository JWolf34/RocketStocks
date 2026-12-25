"""An Alert's graphs, read as of its poll and drawn off the event loop.

A graph never stops an Alert: one that cannot be read or drawn, or is not ready within
GRAPH_SECONDS, is logged, counted and replaced by a line saying so.
"""

import asyncio
import logging
from datetime import datetime

from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from rs_analysis.popularity import MentionsGraph, mentions_graph
from rs_bot.chart import draw_mentions_graph
from rs_bot.layout import GRAPH_FAILED, GRAPH_LATE, PostImage, dollars
from rs_bot.render import clip, day_text
from rs_bot.report import mention_history

logger = logging.getLogger(__name__)

# The longest an Alert waits for its graphs.
GRAPH_SECONDS = 10.0
# Discord's limit on an image's text description.
MAX_DESCRIPTION = 1024


async def popularity_graph(
    session_factory: async_sessionmaker[AsyncSession],
    symbol: str,
    polled_at: datetime,
    *,
    counters: dict[str, int],
) -> PostImage | str:
    """A Popularity Alert's main graph, or the line saying why it is missing. Nothing newer
    than `polled_at` is read."""
    deadline = asyncio.timeout(GRAPH_SECONDS)
    try:
        async with deadline:
            async with session_factory() as session:
                graph = mentions_graph(*await mention_history(session, symbol, polled_at))
            # A late drawing cannot be stopped: its thread finishes, and the next drawing waits for it.
            image = await asyncio.to_thread(draw_mentions_graph, symbol, graph)
            return PostImage("mentions.png", image, _description(symbol, graph))
    except Exception:
        counters["graph_failures_total"] += 1
        logger.exception("could not show the graph of the Alert on %s", symbol)
        return GRAPH_LATE if deadline.expired() else GRAPH_FAILED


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
