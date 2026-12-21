"""Earnings calendar reads."""

from datetime import date

from pydantic import BaseModel, ConfigDict
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from rs_domain import EarningsOrigin, StoredEarnings
from rs_persistence import EarningsSnapshotRepository, EarningsSnapshotRow
from rs_persistence.earnings_snapshots import stored_earnings_from_row


class TickerEarnings(BaseModel):
    """One ticker's rows in the snapshot of one date."""

    model_config = ConfigDict(frozen=True)

    snapshot_date: date
    rows: tuple[StoredEarnings, ...]


async def ticker_earnings(
    session: AsyncSession, ticker: str, snapshot_date: date | None = None
) -> TickerEarnings | None:
    """`ticker`'s rows in the snapshot dated `snapshot_date`, by report date; None when
    nothing is stored there.

    An omitted date is that of the latest nightly snapshot, whether or not it lists
    the ticker: a backfill is history, never "the latest". A date holds the rows of
    every origin, each labelled with its own.
    """
    if snapshot_date is None:
        snapshot_date = await EarningsSnapshotRepository(session).latest_snapshot_date(EarningsOrigin.NIGHTLY)
        if snapshot_date is None:
            return None
    rows = await session.scalars(
        select(EarningsSnapshotRow)
        .where(
            # Every origin, named so the read uses the primary key, which starts with it.
            EarningsSnapshotRow.origin.in_([origin.value for origin in EarningsOrigin]),
            EarningsSnapshotRow.snapshot_date == snapshot_date,
            EarningsSnapshotRow.ticker == ticker,
        )
        .order_by(EarningsSnapshotRow.report_date, EarningsSnapshotRow.origin)
    )
    found = tuple(stored_earnings_from_row(row) for row in rows)
    return TickerEarnings(snapshot_date=snapshot_date, rows=found) if found else None
