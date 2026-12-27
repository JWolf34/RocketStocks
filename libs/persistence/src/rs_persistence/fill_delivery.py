"""The delivery cursor of the fills posted for everyone.

A `paper_fill` row moves like an Alert's: pending or sending to posted or stale, never back.
The sending mark also keeps the channel and the line sent, so a later check reads the right
history for the right text.
"""

from datetime import UTC, datetime

from pydantic import BaseModel, ConfigDict
from sqlalchemy import ColumnElement, func, select
from sqlalchemy.ext.asyncio import AsyncSession

from rs_domain import Delivery, PaperFill
from rs_persistence import _delivery_cursor as cursor
from rs_persistence.models import PaperFillRow
from rs_persistence.paper_trades import fill_from_row


class PendingFill(BaseModel):
    """One undelivered fill. `channel_id` and `post_text` are set once a send has started."""

    model_config = ConfigDict(frozen=True)

    id: int
    fill: PaperFill
    delivery: Delivery = Delivery.PENDING
    sending_at: datetime | None = None
    channel_id: int | None = None
    post_text: str | None = None


class FillDeliveryRepository:
    """Caller owns the commit."""

    def __init__(self, session: AsyncSession) -> None:
        self._session = session

    async def list_undelivered(self, max_attempts: int) -> list[PendingFill]:
        """Every fill still pending or sending that has attempts left, in the order filled."""
        rows = await self._session.scalars(
            select(PaperFillRow)
            .where(PaperFillRow.delivery.in_(cursor.UNDELIVERED), PaperFillRow.post_attempts < max_attempts)
            .order_by(PaperFillRow.id)
        )
        return [
            PendingFill(
                id=row.id,
                fill=fill_from_row(row),
                delivery=Delivery(row.delivery),
                sending_at=None if row.sending_at is None else row.sending_at.astimezone(UTC),
                channel_id=row.channel_id,
                post_text=row.post_text,
            )
            for row in rows
        ]

    async def mark_sending(self, fill_id: int, channel_id: int, text: str) -> bool:
        """Mark that a send of `text` to `channel_id` is about to start. False when the row is
        no longer undelivered."""
        return await cursor.mark_sending(
            self._session, PaperFillRow, _is_fill(fill_id), channel_id=channel_id, post_text=text
        )

    async def recorded_messages(self, channel_id: int, text: str) -> set[int]:
        """The messages already recorded for fills that read the same, so one of them is not
        taken for another fill's."""
        rows = await self._session.scalars(
            select(PaperFillRow.message_id).where(
                PaperFillRow.channel_id == channel_id,
                PaperFillRow.post_text == text,
                PaperFillRow.message_id.is_not(None),
            )
        )
        return {message_id for message_id in rows if message_id is not None}

    async def mark_posted(self, fill_id: int, message_id: int, posted_at: datetime | None = None) -> bool:
        """Record the Discord message; `posted_at` is given for a message found already
        sent. False when the row was already settled."""
        settled = await self._session.scalar(
            cursor.update_undelivered(
                PaperFillRow,
                _is_fill(fill_id),
                delivery=Delivery.POSTED,
                posted_at=func.now() if posted_at is None else posted_at,
                message_id=message_id,
            ).returning(PaperFillRow.id)
        )
        return settled is not None

    async def mark_stale(self, fill_id: int) -> bool:
        """Record that the fill will not be posted. False when already settled."""
        return await cursor.mark_stale(self._session, PaperFillRow, _is_fill(fill_id))

    async def increment_post_attempts(self, fill_id: int) -> int | None:
        """Count one failed post; the new total, or None when there is nothing to retry."""
        return await cursor.increment_post_attempts(self._session, PaperFillRow, _is_fill(fill_id))


def _is_fill(fill_id: int) -> ColumnElement[bool]:
    return PaperFillRow.id == fill_id
