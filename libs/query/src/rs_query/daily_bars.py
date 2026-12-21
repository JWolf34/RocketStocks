"""Daily bar reads."""

from datetime import date

from pydantic import BaseModel, ConfigDict
from sqlalchemy import func, select
from sqlalchemy.ext.asyncio import AsyncSession

from rs_domain import StoredDailyBar
from rs_persistence import DailyBarRepository, DailyBarRow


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
