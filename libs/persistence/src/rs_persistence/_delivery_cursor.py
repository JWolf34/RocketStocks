"""The guarded updates of a delivery row (`delivery`, `sending_at`, `post_attempts`),
shared by Alerts, thread Reports, paper fills and paper notices. A row only moves forward, from
pending or sending to posted or stale: each update names the states it may leave."""

from typing import Any

from sqlalchemy import ColumnElement, Update, func, update
from sqlalchemy.ext.asyncio import AsyncSession

from rs_domain import Delivery
from rs_persistence.models import (
    AlertRow,
    PaperFillRow,
    PaperNoticeRow,
    ReportDeliveryRow,
)

UNDELIVERED = (Delivery.PENDING, Delivery.SENDING)

DeliveryRow = type[AlertRow] | type[ReportDeliveryRow] | type[PaperFillRow] | type[PaperNoticeRow]


def update_undelivered(row: DeliveryRow, is_row: ColumnElement[bool], **values: Any) -> Update:
    """An update of the one row `is_row` names, if it is still undelivered."""
    return update(row).where(is_row, row.delivery.in_(UNDELIVERED)).values(**values)


async def mark_sending(
    session: AsyncSession, row: DeliveryRow, is_row: ColumnElement[bool], **values: Any
) -> bool:
    """`sending_at` (DB clock) keeps the first send's time: a later history check looks
    back from it. `values` are what else to store with the mark. False when the row is no
    longer undelivered."""
    stamp = await session.scalar(
        update_undelivered(
            row, is_row, delivery=Delivery.SENDING, sending_at=func.coalesce(row.sending_at, func.now()), **values
        ).returning(row.sending_at)
    )
    return stamp is not None


async def mark_stale(session: AsyncSession, row: DeliveryRow, is_row: ColumnElement[bool]) -> bool:
    """False when the row was already settled (or never existed)."""
    settled = await session.scalar(
        update_undelivered(row, is_row, delivery=Delivery.STALE).returning(row.delivery)
    )
    return settled is not None


async def increment_post_attempts(
    session: AsyncSession, row: DeliveryRow, is_row: ColumnElement[bool]
) -> int | None:
    """Count one failed post; the new total, or None when there is nothing to retry."""
    return await session.scalar(
        update_undelivered(row, is_row, post_attempts=row.post_attempts + 1).returning(row.post_attempts)
    )
