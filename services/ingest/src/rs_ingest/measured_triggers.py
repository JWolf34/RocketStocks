"""The Triggers whose hits are followed up: the nightly Outcomes job measures each one's
cases, and the daily-bars pass fetches the bars of the stocks they hit first.
"""

from collections.abc import AsyncIterator, Callable
from dataclasses import dataclass
from datetime import datetime

from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from rs_analysis.popularity_surge import RULE_VERSION
from rs_domain import POPULARITY_SURGE
from rs_ingest.replay import replayed_hits
from rs_ingest.selector import Hit


@dataclass(frozen=True)
class MeasuredTrigger:
    """A Trigger's own parts of what is followed up: the name and current rule version
    its candidates and Alerts are stored under, and every hit that version makes over
    its stored history up to a given time."""

    trigger: str
    rule_version: str
    history: Callable[[async_sessionmaker[AsyncSession], datetime], AsyncIterator[Hit]]


POPULARITY = MeasuredTrigger(POPULARITY_SURGE, RULE_VERSION, replayed_hits)
MEASURED_TRIGGERS = (POPULARITY,)
