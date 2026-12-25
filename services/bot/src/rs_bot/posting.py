"""`/setup posting`: what each Trigger posts.

The choice is stored in the database, where ingest reads it on each run of the Trigger's job,
so it needs no restart. The logic here is discord-free; every reply is ephemeral.
"""

import logging

from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from rs_bot.triggers import NEXT_RUN, TRIGGER_LABELS
from rs_domain import VOLUME_SURGE, PostingChoice
from rs_persistence import TriggerPostingRepository

logger = logging.getLogger(__name__)

CHOICE_LABELS = {
    PostingChoice.OFF: "Off",
    PostingChoice.ON: "On",
    PostingChoice.PRICE_MOVES: "Price moves only",
}


class PostingSettings:
    def __init__(self, session_factory: async_sessionmaker[AsyncSession]) -> None:
        self._session_factory = session_factory

    async def set(self, trigger: str, choice: str, member_id: int) -> str:
        """Store what `trigger` posts, unless the choice does not apply to it."""
        chosen = PostingChoice(choice)
        label = TRIGGER_LABELS[trigger]
        if chosen is PostingChoice.PRICE_MOVES and trigger != VOLUME_SURGE:
            return (
                f"{CHOICE_LABELS[chosen]} applies to Volume surge alone: a {label} hit has no price "
                "move to go by. Nothing changed."
            )
        async with self._session_factory() as session:
            repo = TriggerPostingRepository(session)
            before = (await repo.choices())[trigger]
            await repo.set(trigger, chosen)
            await session.commit()
        logger.info(
            "/setup posting: member %d changed %s from %s to %s", member_id, trigger, before, chosen
        )
        return (
            f"{label} posting is now {CHOICE_LABELS[chosen]}. It takes effect at its next run, "
            f"{NEXT_RUN[trigger]}. An Alert already stored still posts, within an hour of its hit."
        )
