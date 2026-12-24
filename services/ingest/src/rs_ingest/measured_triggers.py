"""The Triggers whose hits are followed up: the nightly Outcomes job measures each one's
cases.
"""

from collections.abc import AsyncIterator, Callable, Sequence
from dataclasses import dataclass
from datetime import datetime

from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from rs_analysis.intraday import VOLUME_CURVE
from rs_analysis.popularity_surge import RULE_VERSION
from rs_analysis.volume_surge import RULE_VERSION as VOLUME_RULE_VERSION
from rs_analysis.volume_surge import volume_kind
from rs_domain import POPULARITY_SURGE, VOLUME_SURGE, TradingCalendar, VolumeKind
from rs_ingest.replay import replayed_hits
from rs_ingest.selector import Hit
from rs_ingest.volume_replay import replayed_volume_hits
from rs_ingest.volume_surge import VolumeSurgeSettings


def _one_kind(fired: Sequence[str]) -> str:
    return ""


@dataclass(frozen=True)
class MeasuredTrigger:
    """A Trigger's own parts of what is followed up: the name and current rule version
    its candidates and Alerts are stored under, and every hit that version makes over
    its stored history up to a given time.

    A Trigger with a Track record per kind of hit names the `kinds` and how a hit's
    sub-rules say which it is; with one Track record its kind is "". `rest_of_day` says
    its cases are also measured to the close of the day they hit."""

    trigger: str
    rule_version: str
    history: Callable[[async_sessionmaker[AsyncSession], datetime], AsyncIterator[Hit]]
    kinds: tuple[str, ...] = ("",)
    kind_of: Callable[[Sequence[str]], str] = _one_kind
    rest_of_day: bool = False


POPULARITY = MeasuredTrigger(POPULARITY_SURGE, RULE_VERSION, replayed_hits)


def volume_surge_measured(
    history: Callable[[async_sessionmaker[AsyncSession], datetime], AsyncIterator[Hit]],
) -> MeasuredTrigger:
    """Volume surge over `history`, a replay of its rule."""
    return MeasuredTrigger(
        VOLUME_SURGE,
        VOLUME_RULE_VERSION,
        history,
        kinds=tuple(VolumeKind),
        kind_of=volume_kind,
        rest_of_day=True,
    )


def measured_triggers(
    calendar: TradingCalendar,
    volume: VolumeSurgeSettings,
    curve: Sequence[tuple[float, float]] = VOLUME_CURVE,
) -> tuple[MeasuredTrigger, ...]:
    return (POPULARITY, volume_surge_measured(replayed_volume_hits(calendar, volume, curve)))
