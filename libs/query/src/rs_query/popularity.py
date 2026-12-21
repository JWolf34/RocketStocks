"""Popularity reads."""

from datetime import datetime

from pydantic import BaseModel, ConfigDict
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from rs_domain import PopularitySnapshot, UtcDatetime
from rs_persistence import PopularitySnapshotRow
from rs_persistence.popularity import snapshot_from_row


class PopularityHistory(BaseModel):
    """One ticker's stored snapshots and the poll time range they were read over."""

    model_config = ConfigDict(frozen=True)

    start: UtcDatetime
    end: UtcDatetime
    snapshots: tuple[PopularitySnapshot, ...]


async def popularity_history(
    session: AsyncSession, ticker: str, start: datetime | None = None, end: datetime | None = None
) -> PopularityHistory | None:
    """`ticker`'s snapshots polled in [start, end], oldest first; None when nothing
    is stored there.

    An omitted end is the ticker's latest stored poll. An omitted start is the latest
    stored poll up to the end, so it reads that one snapshot.
    """
    row = PopularitySnapshotRow
    query = select(row).where(row.ticker == ticker)
    if end is not None:
        query = query.where(row.polled_at <= end)
    if start is None:
        query = query.order_by(row.polled_at.desc()).limit(1)
    else:
        query = query.where(row.polled_at >= start).order_by(row.polled_at)
    snapshots = tuple(snapshot_from_row(found) for found in await session.scalars(query))
    if not snapshots:
        return None
    return PopularityHistory(
        start=start or snapshots[0].polled_at, end=end or snapshots[-1].polled_at, snapshots=snapshots
    )
