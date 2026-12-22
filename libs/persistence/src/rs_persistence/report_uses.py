"""report_use: who uses `/report` and whether they share, never what they looked up."""

from datetime import datetime

from sqlalchemy import insert, update
from sqlalchemy.ext.asyncio import AsyncSession

from rs_persistence.models import ReportUseRow


class ReportUseRepository:
    """Caller owns the commit."""

    def __init__(self, session: AsyncSession) -> None:
        self._session = session

    async def record(self, discord_user_id: int, used_at: datetime) -> int:
        """Store one Report shown to a member; its id, to mark it shared later."""
        statement = insert(ReportUseRow).values(discord_user_id=discord_user_id, used_at=used_at)
        return (await self._session.execute(statement.returning(ReportUseRow.id))).scalar_one()

    async def mark_shared(self, use_id: int) -> None:
        await self._session.execute(
            update(ReportUseRow).where(ReportUseRow.id == use_id).values(shared=True)
        )
