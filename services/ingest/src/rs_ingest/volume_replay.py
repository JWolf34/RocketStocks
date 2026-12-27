"""Replay of the Volume surge rule over every stored intraday reading, live and backfilled,
a few sessions at a time so that months of history are never held at once.
"""

from collections.abc import AsyncIterator, Callable, Sequence
from datetime import date, datetime, timedelta
from itertools import batched

from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from rs_analysis.volume_surge import VOLUME_MULTIPLE, VolumeHit
from rs_domain import TradingCalendar, eastern_day
from rs_ingest.volume_surge import VolumeDetector, VolumeSurgeSettings
from rs_persistence import IntradayRepository

# Sessions judged from one read of the daily bars.
CHUNK_SESSIONS = 10


async def replayed_chunks(
    session_factory: async_sessionmaker[AsyncSession],
    calendar: TradingCalendar,
    detector: VolumeDetector,
    now: datetime,
    *,
    multiple: float = VOLUME_MULTIPLE,
    first_only: bool = False,
) -> AsyncIterator[tuple[Sequence[date], list[VolumeHit]]]:
    """The hits of every session from the oldest stored reading to `now`, with the sessions
    they are of, oldest first."""
    async with session_factory() as session:
        oldest = await IntradayRepository(session).earliest_reading_at()
    if oldest is None:
        return
    for days in batched(
        calendar.sessions_in_range(eastern_day(oldest), eastern_day(now)), CHUNK_SESSIONS, strict=False
    ):
        marks = {day: [mark for mark in detector.marks(day) if mark <= now] for day in days}
        yield days, await detector.hits_over(marks, multiple=multiple, first_only=first_only)
        detector.prune(days[-1] + timedelta(days=1))


def replayed_volume_hits(
    calendar: TradingCalendar,
    settings: VolumeSurgeSettings,
    curve: Sequence[tuple[float, float]],
) -> Callable[[async_sessionmaker[AsyncSession], datetime], AsyncIterator[VolumeHit]]:
    """The rule's history as a `MeasuredTrigger` takes it: each stock's first hit of each
    session, which alone makes a case. Without a volume curve it has none."""

    async def history(
        session_factory: async_sessionmaker[AsyncSession], now: datetime
    ) -> AsyncIterator[VolumeHit]:
        if not curve:
            return
        detector = VolumeDetector(session_factory, calendar, settings, curve)
        async for _, hits in replayed_chunks(session_factory, calendar, detector, now, first_only=True):
            for hit in hits:
                yield hit

    return history
