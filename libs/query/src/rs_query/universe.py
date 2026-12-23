"""Universe reads."""

from datetime import date, datetime

from sqlalchemy import Select, case, func, or_, select
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy.orm import InstrumentedAttribute

from rs_domain import UniverseHeader, UniverseListing, UniverseSnapshot
from rs_persistence import UniverseListingRow, UniverseRepository, UniverseSnapshotRow


async def universe_snapshot(session: AsyncSession, day: date | None = None) -> UniverseSnapshot | None:
    """The Universe snapshot of `day`, listings in symbol order, or the latest one when
    `day` is omitted; None when there is none."""
    return await UniverseRepository(session).snapshot(day)


async def universe_header(session: AsyncSession) -> UniverseHeader | None:
    """The latest Universe without its listings; None before the first."""
    return await UniverseRepository(session).latest_header()


async def universe_listing(session: AsyncSession, symbol: str, day: date) -> UniverseListing | None:
    """`symbol`'s listing in the snapshot of `day`; None when it is not in it."""
    row = await session.get(UniverseListingRow, (day, symbol))
    return None if row is None else UniverseListing.model_validate(row, from_attributes=True)


async def security_name(session: AsyncSession, symbol: str, as_of: datetime) -> str | None:
    """The name the newest snapshot no later than `as_of` that lists `symbol` gave it."""
    return await session.scalar(_listed_as_of(UniverseListingRow.security_name, symbol, as_of))


async def optionable(session: AsyncSession, symbol: str, as_of: datetime) -> bool | None:
    """Whether the newest snapshot no later than `as_of` that lists `symbol` marked it
    optionable; None when none lists it."""
    return await session.scalar(_listed_as_of(UniverseListingRow.optionable, symbol, as_of))


def _listed_as_of[T](column: InstrumentedAttribute[T], symbol: str, as_of: datetime) -> Select[tuple[T]]:
    return (
        select(column)
        .join(UniverseSnapshotRow, UniverseSnapshotRow.snapshot_date == UniverseListingRow.snapshot_date)
        .where(UniverseListingRow.symbol == symbol, UniverseSnapshotRow.as_of <= as_of)
        .order_by(UniverseSnapshotRow.snapshot_date.desc())
        .limit(1)
    )


async def search_universe(
    session: AsyncSession, symbol: str, name: str, limit: int
) -> tuple[UniverseListing, ...]:
    """Up to `limit` stocks of the latest Universe: those whose symbol starts with `symbol`
    (an exact one first, being the shortest), then those whose security name holds `name`,
    each group in symbol order. Both matches ignore case."""
    row = UniverseListingRow
    by_symbol = row.symbol.istartswith(symbol, autoescape=True)
    matches = or_(by_symbol, row.security_name.icontains(name, autoescape=True)) if name else by_symbol
    query = (
        select(row)
        .where(row.snapshot_date == select(func.max(UniverseSnapshotRow.snapshot_date)).scalar_subquery(), matches)
        .order_by(case((by_symbol, func.length(row.symbol))).nulls_last(), row.symbol)
        .limit(limit)
    )
    found = await session.scalars(query)
    return tuple(UniverseListing.model_validate(listing, from_attributes=True) for listing in found)
