"""What an Alert shows beyond its stored payload, read as of the Alert's poll, so
that an Alert never shows anything newer than its hit.

Each part reads for itself: one that fails is logged, counted and is None, and the Alert says
it could not be read while the rest still shows.
"""

import asyncio
import logging
from collections.abc import Awaitable, Callable
from dataclasses import dataclass
from datetime import date, datetime
from functools import partial

from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from rs_analysis.alert_note import (
    covers_three_months,
    session_change,
    three_month_high,
    typical_move_before,
)
from rs_analysis.popularity import Normal, UsualRange, chart_start, normal_popularity
from rs_analysis.popularity_score import baseline_window
from rs_analysis.price import LOOKBACK, Gap
from rs_analysis.volume_graph import usual_volume, volume_three_month_high
from rs_domain import (
    PopularitySurgePayload,
    PriceMoveFact,
    TradingCalendar,
    VolumeSurgeFigures,
    eastern_day,
    previous_session,
)
from rs_query import (
    bars_with_benchmark,
    daily_mentions,
    popularity_begins,
    popularity_window,
    security_name,
)

logger = logging.getLogger(__name__)


@dataclass(frozen=True)
class MentionFacts:
    normal: Normal | None  # None when too few polls say what normal is
    at_high: bool
    # The day with the most mentions in the three months, and how many; None with no poll.
    highest: tuple[date, int] | None
    covers_three_months: bool


@dataclass(frozen=True)
class MoveFacts:
    day: date  # the session the price change belongs to
    typical: float | Gap
    day_before: date
    change_before: float | Gap
    typical_before: float | Gap


@dataclass(frozen=True)
class VolumeFacts:
    usual: UsualRange | Gap  # of a full day's shares
    at_high: bool  # the shares so far are already a three-month high


@dataclass(frozen=True)
class AlertFacts:
    """A part that could not be read is None; `name` is also None for a stock no snapshot lists."""

    name: str | None = None
    mentions: MentionFacts | None = None
    move: MoveFacts | None = None
    volume: VolumeFacts | None = None


async def read_part[T](
    session_factory: async_sessionmaker[AsyncSession],
    symbol: str,
    what: str,
    read: Callable[[AsyncSession], Awaitable[T]],
    *,
    counters: dict[str, int],
    post: str = "Alert",
) -> T | None:
    """What `read` answers in its own session, or None, logged and counted, when it fails."""
    try:
        async with session_factory() as session:
            return await read(session)
    except Exception:
        counters["fact_read_failures_total"] += 1
        logger.exception("could not read the %s of the %s on %s", what, post, symbol)
        return None


async def read_alert_facts(
    session_factory: async_sessionmaker[AsyncSession],
    symbol: str,
    payload: PopularitySurgePayload,
    calendar: TradingCalendar,
    *,
    counters: dict[str, int],
) -> AlertFacts:
    as_of = payload.polled_at

    part = partial(read_part, session_factory, symbol, counters=counters)

    price = payload.facts.price_move
    # A quote from before the poll's day is that day's move, not the poll day's.
    quoted = price.quote_time if isinstance(price, PriceMoveFact) else as_of
    name, mentions, move = await asyncio.gather(
        part("company name", lambda s: security_name(s, symbol, as_of)),
        part("mention history", lambda s: _mentions(s, symbol, payload.mentions, as_of)),
        part("daily bars", lambda s: _move(s, symbol, eastern_day(quoted), as_of, calendar)),
    )
    return AlertFacts(name=name, mentions=mentions, move=move)


async def read_volume_facts(
    session_factory: async_sessionmaker[AsyncSession],
    symbol: str,
    figures: VolumeSurgeFigures,
    calendar: TradingCalendar,
    *,
    counters: dict[str, int],
) -> AlertFacts:
    as_of = figures.polled_at
    day = eastern_day(as_of)

    async def volume(session: AsyncSession) -> VolumeFacts:
        stock, benchmark = await bars_with_benchmark(session, symbol, as_of, lookback=LOOKBACK)
        return VolumeFacts(
            usual=usual_volume(stock, benchmark, day),
            at_high=volume_three_month_high(figures.volume, stock, day),
        )

    part = partial(read_part, session_factory, symbol, counters=counters)
    name, traded, move = await asyncio.gather(
        part("company name", lambda s: security_name(s, symbol, as_of)),
        part("usual volume", volume),
        part("daily bars", lambda s: _move(s, symbol, day, as_of, calendar)),
    )
    return AlertFacts(name=name, move=move, volume=traded)


async def _mentions(session: AsyncSession, symbol: str, mentions: int, as_of: datetime) -> MentionFacts:
    day = eastern_day(as_of)
    window = await popularity_window(session, symbol, *baseline_window(day))
    highs = await daily_mentions(session, symbol, chart_start(day), as_of)
    begins = await popularity_begins(session, as_of)
    return MentionFacts(
        normal=normal_popularity(*window),
        at_high=three_month_high(mentions, highs, begins, day),
        highest=max(highs.items(), key=lambda item: (item[1], item[0]), default=None),
        covers_three_months=covers_three_months(begins, day),
    )


async def _move(
    session: AsyncSession, symbol: str, day: date, as_of: datetime, calendar: TradingCalendar
) -> MoveFacts:
    stock, benchmark = await bars_with_benchmark(session, symbol, as_of, lookback=LOOKBACK)
    if not calendar.sessions_in_range(day, day):
        day = previous_session(calendar, day)  # a quote stamped on a closed day carries the last session's move
    before = previous_session(calendar, day)
    return MoveFacts(
        day=day,
        typical=typical_move_before(stock, benchmark, day),
        day_before=before,
        change_before=session_change(stock, before, previous_session(calendar, before)),
        typical_before=typical_move_before(stock, benchmark, before),
    )
