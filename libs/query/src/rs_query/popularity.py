"""Popularity reads.

A poll is a boundary with any stored snapshot; a stock with none at a poll was absent
from that listing.
"""

from datetime import date, datetime, timedelta

from pydantic import BaseModel, ConfigDict
from sqlalchemy import exists, func, select
from sqlalchemy.ext.asyncio import AsyncSession

from rs_domain import (
    PopularitySnapshot,
    UtcDatetime,
    eastern_day,
    eastern_day_start,
)
from rs_persistence import PopularityRepository, PopularitySnapshotRow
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


class LatestPopularity(BaseModel):
    """A stock at the latest poll as of some time: `polled_at` is that poll, and `last`
    the stock's latest snapshot up to it, from that poll or an earlier one."""

    model_config = ConfigDict(frozen=True)

    polled_at: UtcDatetime
    last: PopularitySnapshot

    @property
    def listed(self) -> bool:
        return self.last.polled_at == self.polled_at


async def latest_popularity(session: AsyncSession, ticker: str, as_of: datetime) -> LatestPopularity | None:
    """None when no snapshot of `ticker` was polled up to `as_of`."""
    row = PopularitySnapshotRow
    # The poll first, and the stock read no later than it: one stored between the two
    # reads must not make a listed stock look absent.
    polled_at = await session.scalar(
        select(row.polled_at).where(row.polled_at <= as_of).order_by(row.polled_at.desc()).limit(1)
    )
    if polled_at is None:
        return None
    last = await popularity_history(session, ticker, end=polled_at)
    if last is None:
        return None
    return LatestPopularity(polled_at=polled_at, last=last.snapshots[0])


async def popularity_window(
    session: AsyncSession, ticker: str, start: datetime, end: datetime
) -> tuple[dict[datetime, int], dict[datetime, tuple[int, int]]]:
    """Every poll in [start, end) with its bottom rank (one past the last stored there),
    and `ticker`'s (rank, mentions) at the polls that listed it."""
    repo = PopularityRepository(session)
    present = await repo.readings([ticker], start, end)
    return await repo.bottom_ranks(start, end), present.get(ticker, {})


async def daily_mentions(session: AsyncSession, ticker: str, first: date, as_of: datetime) -> dict[date, int]:
    """`ticker`'s highest mentions on each Eastern day from `first` to the one of `as_of`
    that had any poll, 0 where every poll left it out; nothing polled after `as_of` is read."""
    row = PopularitySnapshotRow
    days = [first + timedelta(days=n) for n in range((eastern_day(as_of) - first).days + 1)]
    # One probe of the time index per day; reading every row to find the days is far slower.
    probes = (
        exists().where(
            row.polled_at >= eastern_day_start(day),
            row.polled_at < eastern_day_start(day + timedelta(days=1)),
            row.polled_at <= as_of,
        )
        for day in days
    )
    found = (await session.execute(select(*(probe.label(f"d{n}") for n, probe in enumerate(probes))))).one()
    highs = {day: 0 for day, any_poll in zip(days, found, strict=True) if any_poll}

    readings = await session.execute(
        select(row.polled_at, row.mentions).where(
            row.ticker == ticker, row.polled_at >= eastern_day_start(first), row.polled_at <= as_of
        )
    )
    for polled_at, mentions in readings:
        day = eastern_day(polled_at)
        highs[day] = max(mentions, highs.get(day, 0))
    return highs


async def popularity_begins(session: AsyncSession, as_of: datetime) -> datetime | None:
    """The first stored poll up to `as_of`, of any stock; None when none is stored."""
    row = PopularitySnapshotRow
    return await session.scalar(select(func.min(row.polled_at)).where(row.polled_at <= as_of))
