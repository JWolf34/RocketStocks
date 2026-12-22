"""The Report: one stock as of one time, built from RocketStocks' own data.

`build_report` reads nothing newer than its as-of time and answers with a finished
`Report`, which every way of sending takes as it is. Each section reads for itself, so
one that fails is logged and says so while the others still show.
"""

import io
import logging
from collections.abc import Awaitable, Callable
from dataclasses import dataclass
from datetime import datetime
from typing import Any

import discord
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from rs_analysis.price import LOOKBACK, price_reading, volume_reading
from rs_bot.render import (
    chart_unavailable,
    price_field,
    render_report,
    unreadable_field,
    volume_field,
)
from rs_domain import BENCHMARK, StoredDailyBar
from rs_query import daily_bars_as_of, security_name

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

    def without_image(self) -> "Report":
        """The same text with no chart, saying so: for when Discord will not take the image."""
        return Report(chart_unavailable(self.embed))


async def _bars(
    session: AsyncSession, symbol: str, as_of: datetime
) -> tuple[tuple[StoredDailyBar, ...], tuple[StoredDailyBar, ...]]:
    """The stock's bars and SPY's over the same span, as known at `as_of`."""
    stock = await daily_bars_as_of(session, symbol, as_of, lookback=LOOKBACK)
    if not stock:
        return (), ()
    return stock, await daily_bars_as_of(session, BENCHMARK, as_of, since=stock[0].session_date)


async def _price(session: AsyncSession, symbol: str, as_of: datetime) -> _Field:
    stock, benchmark = await _bars(session, symbol, as_of)
    return price_field(price_reading(stock, benchmark, is_benchmark=symbol == BENCHMARK))


async def _volume(session: AsyncSession, symbol: str, as_of: datetime) -> _Field:
    return volume_field(volume_reading(*await _bars(session, symbol, as_of)))


# In the order a Report shows them.
_SECTIONS: tuple[tuple[str, Callable[[AsyncSession, str, datetime], Awaitable[_Field]]], ...] = (
    ("Price", _price),
    ("Volume", _volume),
)


async def build_report(
    session_factory: async_sessionmaker[AsyncSession],
    symbol: str,
    as_of: datetime,
    *,
    at_alert: tuple[str, str] | None = None,
    footer: str | None = None,
) -> Report:
    """`at_alert` (the price saved with an Alert) and `footer` are a thread Report's own."""
    try:
        async with session_factory() as session:
            name = await security_name(session, symbol, as_of)
    except Exception:
        logger.exception("could not read the company name for the Report on %s", symbol)
        name = None

    fields = [] if at_alert is None else [at_alert]
    for title, section in _SECTIONS:
        try:
            async with session_factory() as session:
                fields.append(await section(session, symbol, as_of))
        except Exception:
            logger.exception("could not read the %s section of the Report on %s", title, symbol)
            fields.append(unreadable_field(title))
    return Report(render_report(symbol, name, fields, footer=footer))
