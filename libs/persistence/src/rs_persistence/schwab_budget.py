"""schwab_budget: one row through which processes share Schwab's call budget.

Each call takes a slot, and slots are spaced by the caller's interval. A priority caller
(the daemon) reserves the next free slot and waits for it. A background caller (the intraday
backfill) takes a slot only when one is free now and no priority slot has fallen for a while,
so it stands back for as long as the daemon keeps calling. Times are the database's clock,
never a process's, and each method commits its own short transaction.
"""

from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

_RESERVE = text(
    """
    INSERT INTO schwab_budget AS b (id, next_free_at, priority_at)
    VALUES (1, clock_timestamp() + make_interval(secs => :interval), clock_timestamp())
    ON CONFLICT (id) DO UPDATE SET
        next_free_at = greatest(b.next_free_at, clock_timestamp()) + make_interval(secs => :interval),
        priority_at = greatest(b.next_free_at, clock_timestamp())
    RETURNING extract(epoch FROM priority_at - clock_timestamp())
    """
)
_TAKE = text(
    """
    INSERT INTO schwab_budget AS b (id, next_free_at, priority_at)
    VALUES (1, clock_timestamp() + make_interval(secs => :interval), to_timestamp(0))
    ON CONFLICT (id) DO UPDATE SET next_free_at = clock_timestamp() + make_interval(secs => :interval)
    WHERE b.next_free_at <= clock_timestamp()
        AND b.priority_at <= clock_timestamp() - make_interval(secs => :quiet)
    RETURNING id
    """
)
_WAIT = text(
    """
    SELECT extract(epoch FROM
        greatest(next_free_at, priority_at + make_interval(secs => :quiet)) - clock_timestamp())
    FROM schwab_budget WHERE id = 1
    """
)


class SchwabBudget:
    def __init__(self, session_factory: async_sessionmaker[AsyncSession]) -> None:
        self._session_factory = session_factory

    async def reserve(self, interval: float) -> float:
        """Reserve the next free slot; returns the seconds until it."""
        async with self._session_factory() as session:
            delay = await session.scalar(_RESERVE, {"interval": interval})
            await session.commit()
        return max(float(delay), 0.0)

    async def try_take(self, interval: float, quiet: float) -> float:
        """Take a slot now if one is free and no priority slot fell in the last `quiet`
        seconds; returns 0 when taken, else the seconds until it is worth trying again."""
        async with self._session_factory() as session:
            if await session.scalar(_TAKE, {"interval": interval, "quiet": quiet}) is not None:
                await session.commit()
                return 0.0
            delay = await session.scalar(_WAIT, {"quiet": quiet})
        # The other holder's commit can land between the two statements; never 0, which means taken.
        return max(float(delay), 0.01)
