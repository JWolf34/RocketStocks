"""outcome and track_record reads."""

from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from rs_domain import Outcome, TrackRecord
from rs_persistence import OutcomeRow, TrackRecordRow
from rs_persistence.track_records import outcome_from_row, track_record_from_row


async def track_records(
    session: AsyncSession, trigger: str, rule_version: str, kind: str = ""
) -> list[TrackRecord]:
    """A Trigger version's Track record of one kind of its hits ("" for a Trigger with one
    Track record), one row per horizon in horizon order; empty when the nightly job has
    not measured it yet."""
    rows = await session.scalars(
        select(TrackRecordRow)
        .where(
            TrackRecordRow.trigger == trigger,
            TrackRecordRow.rule_version == rule_version,
            TrackRecordRow.kind == kind,
        )
        .order_by(TrackRecordRow.horizon)
    )
    return [track_record_from_row(row) for row in rows]


async def latest_track_records(session: AsyncSession, trigger: str, kind: str = "") -> list[TrackRecord]:
    """The Track record of the Trigger's most recently measured rule version, of one kind; empty
    when the nightly job has measured none."""
    version = await session.scalar(
        select(TrackRecordRow.rule_version)
        .where(TrackRecordRow.trigger == trigger)
        .order_by(TrackRecordRow.computed_at.desc())
        .limit(1)
    )
    return [] if version is None else await track_records(session, trigger, version, kind)


async def stock_outcomes(session: AsyncSession, trigger: str, rule_version: str, symbol: str) -> list[Outcome]:
    """One stock's Outcomes under a Trigger version, every case and horizon measured."""
    rows = await session.scalars(
        select(OutcomeRow).where(
            OutcomeRow.trigger == trigger, OutcomeRow.rule_version == rule_version, OutcomeRow.symbol == symbol
        )
    )
    return [outcome_from_row(row) for row in rows]
