"""Alert reads."""

from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from rs_domain import Announcement, Delivery, fired_rules
from rs_persistence import AlertRow


async def announcements(session: AsyncSession, trigger: str, symbol: str) -> list[Announcement]:
    """A stock's posted Alerts and replies of one Trigger, every rule version."""
    rows = await session.scalars(
        select(AlertRow).where(
            AlertRow.trigger == trigger,
            AlertRow.symbol == symbol,
            AlertRow.delivery == Delivery.POSTED,
            AlertRow.posted_at.is_not(None),
        )
    )
    return [
        Announcement.model_validate(
            {
                "day": row.day,
                "rule_version": row.rule_version,
                "triggered_at": row.triggered_at,
                "posted_at": row.posted_at,
                "reply": row.reply_to is not None,
                "fired": fired_rules(row.payload),
            }
        )
        for row in rows
    ]
