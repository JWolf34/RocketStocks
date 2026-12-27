"""Daily bar reads."""

from datetime import date, datetime, timedelta

from pydantic import BaseModel, ConfigDict
from sqlalchemy import and_, func, or_, select
from sqlalchemy.ext.asyncio import AsyncSession

from rs_domain import BENCHMARK, StoredDailyBar, eastern_day
from rs_persistence import DailyBarRepository, DailyBarRow
from rs_persistence.daily_bars import daily_bar_from_row


class DailyBars(BaseModel):
    """One symbol's stored bars and the session range they were read over."""

    model_config = ConfigDict(frozen=True)

    start: date
    end: date
    bars: tuple[StoredDailyBar, ...]


async def daily_bars(
    session: AsyncSession, symbol: str, start: date | None = None, end: date | None = None
) -> DailyBars | None:
    """`symbol`'s bars with a session date in [start, end], oldest first; None when
    nothing is stored there.

    An omitted end is the symbol's latest stored session. An omitted start is the
    latest stored session up to the end, so it reads that one bar.
    """
    last = end or date.max
    if start is None:
        query = select(func.max(DailyBarRow.session_date)).where(
            DailyBarRow.symbol == symbol, DailyBarRow.session_date <= last
        )
        start = await session.scalar(query)
        if start is None:
            return None
        # A bar stored since that query must not widen a read that asked for one.
        last = end or start
    bars = await DailyBarRepository(session).list_range(symbol, start, last)
    if not bars:
        return None
    return DailyBars(start=start, end=end or bars[-1].session_date, bars=tuple(bars))


async def daily_bars_as_of(
    session: AsyncSession,
    symbol: str,
    as_of: datetime,
    *,
    since: date | None = None,
    lookback: timedelta | None = None,
) -> tuple[StoredDailyBar, ...]:
    """`symbol`'s bars that were known at `as_of`, oldest first: every earlier Eastern day's
    session, and that day's own only if it was fetched by then. They start at `since`, or
    `lookback` before the latest of them; with neither, at the first."""
    row = DailyBarRow
    day = eastern_day(as_of)
    known = and_(
        row.symbol == symbol,
        or_(row.session_date < day, and_(row.session_date == day, row.fetched_at <= as_of)),
    )
    if since is None and lookback is not None:
        latest = await session.scalar(select(func.max(row.session_date)).where(known))
        if latest is None:
            return ()
        since = latest - lookback
    query = select(row).where(known, row.session_date >= (since or date.min))
    rows = await session.scalars(query.order_by(row.session_date))
    return tuple(daily_bar_from_row(found) for found in rows)


async def bars_with_benchmark(
    session: AsyncSession, symbol: str, as_of: datetime, *, lookback: timedelta
) -> tuple[tuple[StoredDailyBar, ...], tuple[StoredDailyBar, ...]]:
    """`symbol`'s bars and SPY's over the same span, as known at `as_of`; both empty when the
    stock has none."""
    stock = await daily_bars_as_of(session, symbol, as_of, lookback=lookback)
    if not stock:
        return (), ()
    return stock, await daily_bars_as_of(session, BENCHMARK, as_of, since=stock[0].session_date)
