"""paper_notice: what happened to an account without the player asking, and the direct
message telling them.

Ingest writes a notice in the transaction that makes the change. The bot shows it in the
player's positions and sends it once: its delivery moves like an Alert's, from pending or
sending to posted or stale, never back.
"""

from datetime import UTC, datetime

from pydantic import BaseModel, ConfigDict
from sqlalchemy import ColumnElement, func, select
from sqlalchemy.ext.asyncio import AsyncSession

from rs_domain import Delivery, NoticeFacts, NoticeKind, PaperNotice
from rs_persistence import _delivery_cursor as cursor
from rs_persistence.models import PaperNoticeRow

# Wakes the bot when a notice is written, to send it; the bot also sweeps.
NOTICE_NOTIFY_CHANNEL = "paper_notice"


class PendingNotice(BaseModel):
    """One notice not yet sent. `post_text` is set once a send has started."""

    model_config = ConfigDict(frozen=True)

    notice: PaperNotice
    delivery: Delivery = Delivery.PENDING
    sending_at: datetime | None = None
    post_text: str | None = None


def _to_notice(row: PaperNoticeRow) -> PaperNotice:
    return PaperNotice(
        id=row.id,
        player_id=row.player_id,
        kind=NoticeKind(row.kind),
        symbol=row.symbol,
        happened_at=row.happened_at.astimezone(UTC),
        facts=NoticeFacts.model_validate(row.facts),
    )


class PaperNoticeRepository:
    """Caller owns the commit."""

    def __init__(self, session: AsyncSession) -> None:
        self._session = session

    async def add(
        self, player_id: int, kind: NoticeKind, symbol: str, happened_at: datetime, facts: NoticeFacts
    ) -> int:
        """Store a notice and wake the bot."""
        row = PaperNoticeRow(
            player_id=player_id,
            kind=kind.value,
            symbol=symbol,
            happened_at=happened_at,
            facts=facts.model_dump(mode="json", exclude_none=True),
        )
        self._session.add(row)
        await self._session.flush()
        await self._session.execute(select(func.pg_notify(NOTICE_NOTIFY_CHANNEL, str(row.id))))
        return row.id

    async def since(self, player_id: int, after: datetime) -> list[PaperNotice]:
        """A player's notices of what happened at or after `after`, the newest first."""
        rows = await self._session.scalars(
            select(PaperNoticeRow)
            .where(PaperNoticeRow.player_id == player_id, PaperNoticeRow.happened_at >= after)
            .order_by(PaperNoticeRow.happened_at.desc(), PaperNoticeRow.id.desc())
        )
        return [_to_notice(row) for row in rows]

    async def list_undelivered(self, max_attempts: int) -> list[PendingNotice]:
        """Every notice still pending or sending that has attempts left, oldest first."""
        rows = await self._session.scalars(
            select(PaperNoticeRow)
            .where(PaperNoticeRow.delivery.in_(cursor.UNDELIVERED), PaperNoticeRow.post_attempts < max_attempts)
            .order_by(PaperNoticeRow.id)
        )
        return [
            PendingNotice(
                notice=_to_notice(row),
                delivery=Delivery(row.delivery),
                sending_at=None if row.sending_at is None else row.sending_at.astimezone(UTC),
                post_text=row.post_text,
            )
            for row in rows
        ]

    async def mark_sending(self, notice_id: int, text: str) -> bool:
        """Mark that a send of `text` is about to start. False when the notice is no longer
        undelivered."""
        return await cursor.mark_sending(self._session, PaperNoticeRow, _is_notice(notice_id), post_text=text)

    async def recorded_messages(self, player_id: int, text: str) -> set[int]:
        """The messages already recorded for the player's notices that read the same."""
        rows = await self._session.scalars(
            select(PaperNoticeRow.message_id).where(
                PaperNoticeRow.player_id == player_id,
                PaperNoticeRow.post_text == text,
                PaperNoticeRow.message_id.is_not(None),
            )
        )
        return {message_id for message_id in rows if message_id is not None}

    async def mark_posted(self, notice_id: int, message_id: int) -> bool:
        settled = await self._session.scalar(
            cursor.update_undelivered(
                PaperNoticeRow,
                _is_notice(notice_id),
                delivery=Delivery.POSTED,
                posted_at=func.now(),
                message_id=message_id,
            ).returning(PaperNoticeRow.id)
        )
        return settled is not None

    async def mark_stale(self, notice_id: int) -> bool:
        """Record that the notice will not be sent. False when already settled."""
        return await cursor.mark_stale(self._session, PaperNoticeRow, _is_notice(notice_id))

    async def increment_post_attempts(self, notice_id: int) -> int | None:
        """Count one failed send; the new total, or None when there is nothing to retry."""
        return await cursor.increment_post_attempts(self._session, PaperNoticeRow, _is_notice(notice_id))


def _is_notice(notice_id: int) -> ColumnElement[bool]:
    return PaperNoticeRow.id == notice_id
