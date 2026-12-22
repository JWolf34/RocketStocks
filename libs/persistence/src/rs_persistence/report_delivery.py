"""The delivery cursor of the Reports owed to Alerts' threads.

A row is queued when its Alert is recorded as posted (`AlertRepository.mark_posted`) and
moves like an Alert's: pending or sending to posted or stale, never back.
"""

from datetime import UTC, datetime

from pydantic import BaseModel, ConfigDict
from sqlalchemy import ColumnElement, func, select
from sqlalchemy.ext.asyncio import AsyncSession

from rs_domain import Alert, Delivery
from rs_persistence import _delivery_cursor as cursor
from rs_persistence.alerts import alert_from_row
from rs_persistence.models import AlertRow, ReportDeliveryRow


class PendingReport(BaseModel):
    """One undelivered Report: its Alert, the thread it goes into (None until the thread
    is started), and its own delivery state."""

    model_config = ConfigDict(frozen=True)

    alert_id: int
    alert: Alert
    thread_id: int | None = None
    delivery: Delivery = Delivery.PENDING
    sending_at: datetime | None = None


class ReportDeliveryRepository:
    """Caller owns the commit."""

    def __init__(self, session: AsyncSession) -> None:
        self._session = session

    async def list_undelivered(self, max_attempts: int) -> list[PendingReport]:
        """Every Report still pending or sending that has attempts left, in Alert order."""
        row = ReportDeliveryRow
        query = (
            select(row, AlertRow)
            .join(AlertRow, AlertRow.id == row.alert_id)
            .where(row.delivery.in_(cursor.UNDELIVERED), row.post_attempts < max_attempts)
            .order_by(row.alert_id)
        )
        return [
            PendingReport(
                alert_id=report.alert_id,
                alert=alert_from_row(alert),
                thread_id=alert.thread_id,
                delivery=Delivery(report.delivery),
                sending_at=None if report.sending_at is None else report.sending_at.astimezone(UTC),
            )
            for report, alert in (await self._session.execute(query)).all()
        ]

    async def mark_sending(self, alert_id: int) -> bool:
        """Mark that a send is about to start. False when the row is no longer undelivered."""
        return await cursor.mark_sending(self._session, ReportDeliveryRow, _is_report(alert_id))

    async def mark_posted(self, alert_id: int, message_id: int, posted_at: datetime | None = None) -> bool:
        """Record the Discord message; `posted_at` is given for a message found already
        sent. False when the row was already settled."""
        settled = await self._session.scalar(
            cursor.update_undelivered(
                ReportDeliveryRow,
                _is_report(alert_id),
                delivery=Delivery.POSTED,
                posted_at=func.now() if posted_at is None else posted_at,
                message_id=message_id,
            ).returning(ReportDeliveryRow.alert_id)
        )
        return settled is not None

    async def mark_stale(self, alert_id: int) -> bool:
        """Record that the Report was given up as too old. False when already settled."""
        return await cursor.mark_stale(self._session, ReportDeliveryRow, _is_report(alert_id))

    async def increment_post_attempts(self, alert_id: int) -> int | None:
        """Count one failed post; the new total, or None when there is nothing to retry."""
        return await cursor.increment_post_attempts(self._session, ReportDeliveryRow, _is_report(alert_id))


def _is_report(alert_id: int) -> ColumnElement[bool]:
    return ReportDeliveryRow.alert_id == alert_id
