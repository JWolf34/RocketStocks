"""paper_view: who opened their positions or the Leaderboard, and when."""

from datetime import datetime

from sqlalchemy import insert
from sqlalchemy.ext.asyncio import AsyncSession

from rs_domain import PaperView
from rs_persistence.models import PaperViewRow


class PaperViewRepository:
    """Caller owns the commit."""

    def __init__(self, session: AsyncSession) -> None:
        self._session = session

    async def record(self, discord_user_id: int, view: PaperView, viewed_at: datetime) -> None:
        await self._session.execute(
            insert(PaperViewRow).values(discord_user_id=discord_user_id, view=view.value, viewed_at=viewed_at)
        )
