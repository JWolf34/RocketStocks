"""The Report: one stock as of one time, built from RocketStocks' own data.

`build_report` reads nothing newer than its as-of time and answers with a finished
`Report`, which every way of sending takes as it is. Each section reads for itself, so
one that fails is logged, counted and says so while the others still show. The chart is read and
drawn the same way: without it the text says it is unavailable. The past surges are read
once for their section, the chart's marks and the Track record.
"""

import asyncio
import io
import logging
from collections.abc import Awaitable, Callable
from dataclasses import dataclass
from datetime import datetime
from typing import Any

import discord
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from rs_analysis.popularity import (
    ChartData,
    chart_data,
    chart_start,
    normal_popularity,
)
from rs_analysis.popularity_score import baseline_window
from rs_analysis.price import LOOKBACK, price_reading, volume_reading
from rs_analysis.surges import Surge, past_surges
from rs_bot.chart import draw_chart
from rs_bot.render import (
    CHART_UNAVAILABLE,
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
    StoredDailyBar,
    TrackRecord,
    eastern_day,
)
from rs_query import (
    daily_bars_as_of,
    daily_mentions,
    latest_popularity,
    latest_track_records,
    popularity_begins,
    popularity_window,
    posted_alerts,
    security_name,
    stock_outcomes,
)

logger = logging.getLogger(__name__)

_Field = tuple[str, str]


@dataclass(frozen=True)
class Report:
    """A finished Report: its text and, when it has one, the image shown above it."""

    embed: discord.Embed
    image: bytes | None = None

    def message(self) -> dict[str, Any]:
        """The arguments that send it. A file is read once when sent, so each call makes one."""
        if self.image is None:
            return {"embed": self.embed}
        return {"embed": self.embed, "file": discord.File(io.BytesIO(self.image), filename="report.png")}

    def without_chart(self) -> "Report":
        """The same text saying the chart is unavailable, with no image."""
        embed = self.embed.copy()
        embed.description = CHART_UNAVAILABLE
        return Report(embed)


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


# In the order a Report shows them.
_SECTIONS: tuple[tuple[str, Callable[[AsyncSession, str, datetime], Awaitable[_Field]]], ...] = (
    ("Popularity", _popularity),
    ("Price", _price),
    ("Volume", _volume),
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
    embed = render_report(symbol, name, fields, footer=footer)
    try:
        async with session_factory() as session:
            data = await _chart_data(session, symbol, as_of, surges)
        # Drawn with the session closed: renders queue for each other.
        return Report(embed, image=await asyncio.to_thread(draw_chart, symbol, data))
    except Exception:
        failed("draw the chart")
        return Report(embed).without_chart()
