"""Universe reads."""

from datetime import date

from sqlalchemy.ext.asyncio import AsyncSession

from rs_domain import UniverseSnapshot
from rs_persistence import UniverseRepository


async def universe_snapshot(session: AsyncSession, day: date | None = None) -> UniverseSnapshot | None:
    """The Universe snapshot of `day`, listings in symbol order, or the latest one when
    `day` is omitted; None when there is none."""
    return await UniverseRepository(session).snapshot(day)
