"""universe_snapshot and universe_listing: the daily Universe, stored whole by session date."""

from collections.abc import Collection
from datetime import UTC, date

from sqlalchemy import func, select
from sqlalchemy.dialects.postgresql import insert as pg_insert
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy.orm import InstrumentedAttribute

from rs_domain import UniverseCounts, UniverseHeader, UniverseListing, UniverseSnapshot
from rs_persistence._bulk import insert_rows
from rs_persistence.models import UniverseListingRow, UniverseSnapshotRow


def _header_from_row(row: UniverseSnapshotRow) -> UniverseHeader:
    return UniverseHeader(
        snapshot_date=row.snapshot_date,
        as_of=row.as_of.astimezone(UTC),
        counts=UniverseCounts.model_validate(row, from_attributes=True),
        optionable_carried=row.optionable_carried,
    )


class UniverseRepository:
    """Caller owns the commit, so a snapshot's header and listings commit together."""

    def __init__(self, session: AsyncSession) -> None:
        self._session = session

    async def save(self, snapshot: UniverseSnapshot) -> bool:
        """Store the snapshot unless its date already has one; returns whether it was stored.

        The listings go in as a few bulk inserts (the driver caps the parameters of one
        statement) inside the caller's transaction.
        """
        header = snapshot.model_dump(mode="python", exclude={"listings", "counts"}) | snapshot.counts.model_dump()
        stored = await self._session.scalar(
            pg_insert(UniverseSnapshotRow)
            .values(header)
            .on_conflict_do_nothing()
            .returning(UniverseSnapshotRow.snapshot_date)
        )
        if stored is None:
            return False
        await insert_rows(
            self._session,
            UniverseListingRow,
            ({"snapshot_date": snapshot.snapshot_date, **listing.model_dump()} for listing in snapshot.listings),
        )
        return True

    async def header(self, day: date) -> UniverseHeader | None:
        """The snapshot of `day` without its listings; None when none was taken."""
        row = await self._session.get(UniverseSnapshotRow, day)
        return _header_from_row(row) if row is not None else None

    async def latest_header(self, before: date | None = None) -> UniverseHeader | None:
        """The newest snapshot without its listings, or the newest dated before `before`;
        None when there is none."""
        query = select(UniverseSnapshotRow)
        if before is not None:
            query = query.where(UniverseSnapshotRow.snapshot_date < before)
        row = await self._session.scalar(query.order_by(UniverseSnapshotRow.snapshot_date.desc()).limit(1))
        return _header_from_row(row) if row is not None else None

    async def latest(self) -> UniverseSnapshot | None:
        """The latest Universe: every listing of the newest snapshot with its optionable flag
        and the snapshot's As-of; None before the first."""
        return await self.snapshot()

    async def snapshot(self, day: date | None = None) -> UniverseSnapshot | None:
        """The snapshot of `day` with its listings in symbol order, or the newest one when
        `day` is omitted; None when there is none."""
        header = await (self.latest_header() if day is None else self.header(day))
        if header is None:
            return None
        rows = await self._session.scalars(
            select(UniverseListingRow)
            .where(UniverseListingRow.snapshot_date == header.snapshot_date)
            .order_by(UniverseListingRow.symbol)
        )
        listings = tuple(UniverseListing.model_validate(row, from_attributes=True) for row in rows)
        return UniverseSnapshot(**header.model_dump(), listings=listings)

    async def latest_symbols(self) -> list[str]:
        """The symbols of the newest snapshot in symbol order; empty before the first."""
        newest = select(func.max(UniverseSnapshotRow.snapshot_date)).scalar_subquery()
        symbols = await self._session.scalars(
            select(UniverseListingRow.symbol)
            .where(UniverseListingRow.snapshot_date == newest)
            .order_by(UniverseListingRow.symbol)
        )
        return list(symbols)

    async def lists(self, symbol: str, day: date) -> bool:
        """Whether the snapshot of `day` lists `symbol`."""
        return await self._session.get(UniverseListingRow, (day, symbol)) is not None

    async def missing_from_latest(self, symbols: Collection[str], snapshots: int) -> set[str]:
        """Those of `symbols` that none of the newest `snapshots` stored lists; none while
        fewer are stored."""
        if not symbols:
            return set()
        days = list(
            await self._session.scalars(
                select(UniverseSnapshotRow.snapshot_date)
                .order_by(UniverseSnapshotRow.snapshot_date.desc())
                .limit(snapshots)
            )
        )
        if len(days) < snapshots:
            return set()
        listed = await self._session.scalars(
            select(UniverseListingRow.symbol).where(
                UniverseListingRow.snapshot_date.in_(days), UniverseListingRow.symbol.in_(symbols)
            )
        )
        return set(symbols) - set(listed)

    async def optionable_symbols(self, day: date) -> set[str]:
        """The symbols flagged optionable in the snapshot of `day`."""
        symbols = await self._session.scalars(
            select(UniverseListingRow.symbol).where(
                UniverseListingRow.snapshot_date == day, UniverseListingRow.optionable
            )
        )
        return set(symbols)

    async def reference_counts(self) -> UniverseCounts | None:
        """What the next night's files are measured against: the listing counts of the newest
        snapshot, and each optionable source's count from the newest snapshot that had a
        usable one. None before the first snapshot."""
        latest = await self.latest_header()
        if latest is None:
            return None
        return UniverseCounts(
            nasdaq_listed=latest.counts.nasdaq_listed,
            other_listed=latest.counts.other_listed,
            options_symbols=await self._latest_count(UniverseSnapshotRow.options_symbols),
            cboe_symbols=await self._latest_count(UniverseSnapshotRow.cboe_symbols),
        )

    async def _latest_count(self, column: InstrumentedAttribute[int | None]) -> int | None:
        return await self._session.scalar(
            select(column).where(column.is_not(None)).order_by(UniverseSnapshotRow.snapshot_date.desc()).limit(1)
        )
