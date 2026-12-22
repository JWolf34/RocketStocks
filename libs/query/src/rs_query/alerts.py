"""Alert reads."""

from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from rs_domain import Delivery, PostedAlert
from rs_persistence import AlertRow


async def posted_alerts(session: AsyncSession, trigger: str, symbol: str) -> list[PostedAlert]:
    """A stock's posted Alerts (not replies) of one Trigger, every rule version."""
    rows = await session.scalars(
        select(AlertRow).where(
            AlertRow.trigger == trigger,
            AlertRow.symbol == symbol,
            AlertRow.reply_to.is_(None),
            AlertRow.delivery == Delivery.POSTED,
            AlertRow.posted_at.is_not(None),
        )
    )
    return [PostedAlert.model_validate(row, from_attributes=True) for row in rows]
