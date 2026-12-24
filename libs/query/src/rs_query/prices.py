"""The latest price stored for each of some stocks, to value what a player holds."""

from collections.abc import Collection
from datetime import date

from pydantic import BaseModel, ConfigDict
from sqlalchemy import ARRAY, Text, cast, func, select, true
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy.orm import aliased

from rs_domain import BENCHMARK, IntradayReading, StoredDailyBar, eastern_day
from rs_persistence import (
    DailyBarRepository,
    DailyBarRow,
    IntradayPollRow,
    IntradayReadingRow,
)
from rs_persistence.daily_bars import daily_bar_from_row


class LatestPrices(BaseModel):
    """Each stock's latest intraday reading and latest daily bar, where one is stored.
    `market_day` is the latest session any price is stored for: that of the latest poll or
    of the benchmark's latest bar."""

    model_config = ConfigDict(frozen=True)

    readings: dict[str, IntradayReading]
    closes: dict[str, StoredDailyBar]
    market_day: date | None


async def latest_prices(session: AsyncSession, symbols: Collection[str]) -> LatestPrices:
    reading, bar = IntradayReadingRow, DailyBarRow
    wanted = func.unnest(cast(list(symbols), ARRAY(Text))).table_valued("symbol").render_derived()
    # A lateral read per stock: each is the end of an index, never a scan of its history.
    last_reading = aliased(
        reading,
        select(reading).where(reading.symbol == wanted.c.symbol).order_by(reading.polled_at.desc()).limit(1).lateral(),
    )
    last_bar = aliased(
        bar, select(bar).where(bar.symbol == wanted.c.symbol).order_by(bar.session_date.desc()).limit(1).lateral()
    )
    readings = await session.scalars(select(last_reading).select_from(wanted).join(last_reading, true()))
    bars = await session.scalars(select(last_bar).select_from(wanted).join(last_bar, true()))
    polled = await session.scalar(select(func.max(IntradayPollRow.polled_at)))
    benchmark = (await DailyBarRepository(session).latest_session_dates([BENCHMARK])).get(BENCHMARK)
    days = [day for day in (polled and eastern_day(polled), benchmark) if day is not None]
    return LatestPrices(
        readings={row.symbol: IntradayReading.model_validate(row, from_attributes=True) for row in readings},
        closes={row.symbol: daily_bar_from_row(row) for row in bars},
        market_day=max(days, default=None),
    )
