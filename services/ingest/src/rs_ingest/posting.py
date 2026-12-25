"""What a Trigger may post on one run of its job: its choice from `/setup posting`, and whether
it shares the daily budget.

Each run reads the stored choices once and uses them throughout, so a change applies from the
next run. A read that fails fails the run: no choice is ever assumed.
"""

from dataclasses import dataclass

from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from rs_analysis.volume_surge import SubRule
from rs_domain import PostingChoice
from rs_ingest.selector import (
    BAR_TARGET_PER_DAY,
    SHARED_BAR_TARGET,
    SHARED_BUDGET,
    Budget,
    Hit,
)
from rs_persistence import TriggerPostingRepository


@dataclass(frozen=True)
class Posting:
    choice: PostingChoice
    # Whether two or more Triggers post, and so share the budget and its bars.
    shared: bool

    @property
    def budget(self) -> Budget | None:
        """None for a Trigger posting alone, which the selector takes as its default."""
        return SHARED_BUDGET if self.shared else None

    @property
    def bar_target(self) -> int:
        return SHARED_BAR_TARGET if self.shared else BAR_TARGET_PER_DAY

    def posts(self, hit: Hit) -> bool:
        if self.choice is PostingChoice.PRICE_MOVES:
            return SubRule.PRICE_MOVE in hit.fired
        return self.choice is PostingChoice.ON


async def read_posting(session_factory: async_sessionmaker[AsyncSession], trigger: str) -> Posting:
    async with session_factory() as session:
        choices = await TriggerPostingRepository(session).choices()
    return Posting(
        choice=choices[trigger],
        shared=sum(choice is not PostingChoice.OFF for choice in choices.values()) >= 2,
    )
