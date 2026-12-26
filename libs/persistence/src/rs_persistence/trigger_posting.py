"""trigger_posting: what each Trigger posts."""

from collections import defaultdict

from sqlalchemy import select
from sqlalchemy.dialects.postgresql import insert
from sqlalchemy.ext.asyncio import AsyncSession

from rs_domain import DEFAULT_POSTING, PostingChoice
from rs_persistence.models import TriggerPostingRow


class TriggerPostingRepository:
    """Caller owns the commit."""

    def __init__(self, session: AsyncSession) -> None:
        self._session = session

    async def choices(self) -> dict[str, PostingChoice]:
        """What each Trigger posts: the stored choices over the defaults. Looking up a
        Trigger in neither gives off."""
        rows = await self._session.execute(select(TriggerPostingRow.trigger, TriggerPostingRow.choice))
        stored = {trigger: PostingChoice(choice) for trigger, choice in rows}
        return defaultdict(lambda: PostingChoice.OFF, DEFAULT_POSTING | stored)

    async def set(self, trigger: str, choice: PostingChoice) -> None:
        statement = insert(TriggerPostingRow).values(trigger=trigger, choice=choice)
        await self._session.execute(
            statement.on_conflict_do_update(
                index_elements=[TriggerPostingRow.trigger], set_={"choice": statement.excluded.choice}
            )
        )
