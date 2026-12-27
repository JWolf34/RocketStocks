"""Earnings calendar reads."""

from datetime import date, datetime

from pydantic import BaseModel, ConfigDict
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from rs_domain import EarningsOrigin, StoredEarnings, eastern_day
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

    An omitted date reads the latest nightly snapshot alone, whether or not it lists
    the ticker: a backfill is history, never "the latest". A named date holds the rows
    of every origin, each labelled with its own.
    """
    origins = tuple(EarningsOrigin)
    if snapshot_date is None:
        origins = (EarningsOrigin.NIGHTLY,)
        snapshot_date = await EarningsSnapshotRepository(session).latest_snapshot_date(EarningsOrigin.NIGHTLY)
        if snapshot_date is None:
            return None
    rows = await session.scalars(
        select(EarningsSnapshotRow)
        .where(
            # Named even when it is every origin: the primary key starts with it.
            EarningsSnapshotRow.origin.in_([origin.value for origin in origins]),
            EarningsSnapshotRow.snapshot_date == snapshot_date,
            EarningsSnapshotRow.ticker == ticker,
        )
        .order_by(EarningsSnapshotRow.report_date, EarningsSnapshotRow.origin)
    )
    found = tuple(stored_earnings_from_row(row) for row in rows)
    return TickerEarnings(snapshot_date=snapshot_date, rows=found) if found else None


class UpcomingEarnings(BaseModel):
    """What the latest nightly snapshot says of one ticker's next report; `report` is None
    when it lists none."""

    model_config = ConfigDict(frozen=True)

    snapshot_date: date
    report: StoredEarnings | None


async def upcoming_earnings(session: AsyncSession, ticker: str, as_of: datetime) -> UpcomingEarnings | None:
    """`ticker`'s first report on or after the Eastern day of `as_of`, from the latest nightly
    snapshot fetched by then; None when there is no such snapshot."""
    day = eastern_day(as_of)
    row = EarningsSnapshotRow
    latest = await session.scalar(
        select(row.snapshot_date)
        .where(row.origin == EarningsOrigin.NIGHTLY.value, row.snapshot_date <= day, row.fetched_at <= as_of)
        .order_by(row.snapshot_date.desc())
        .limit(1)
    )
    if latest is None:
        return None
    report = await EarningsSnapshotRepository(session).next_report(EarningsOrigin.NIGHTLY, latest, ticker, day)
    return UpcomingEarnings(snapshot_date=latest, report=report)
