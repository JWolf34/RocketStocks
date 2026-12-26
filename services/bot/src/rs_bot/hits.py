"""One Trigger's stored history on a stock, read for a Report and for what a Volume surge
Alert draws of the stock's past surges."""

from datetime import date, datetime

from sqlalchemy.ext.asyncio import AsyncSession

from rs_analysis.past_hits import TRACK_RECORD_KINDS, PastHit, past_hits
from rs_domain import BENCHMARK, VOLUME_SURGE, Announcement, TrackRecord, eastern_day
from rs_query import (
    announcements,
    daily_bars_as_of,
    latest_track_records,
    stock_outcomes,
)


async def trigger_history(
    session: AsyncSession, trigger: str, symbol: str, as_of: datetime
) -> tuple[dict[str, list[TrackRecord]], list[Announcement], tuple[PastHit, ...]]:
    """One Trigger's Track record of each kind, the stock's posted Alerts and replies of it,
    and its past hits."""
    records = {kind: await latest_track_records(session, trigger, kind) for kind in TRACK_RECORD_KINDS[trigger]}
    # One run writes every kind and horizon.
    measured = next((rows[0] for rows in records.values() if rows), None)
    outcomes = [] if measured is None else await stock_outcomes(session, trigger, measured.rule_version, symbol)
    announced = await announcements(session, trigger, symbol)
    days = [outcome.day for outcome in outcomes] + [found.day for found in announced]
    benchmark = await daily_bars_as_of(session, BENCHMARK, as_of, since=min(days)) if days else ()
    found = past_hits(
        trigger,
        outcomes,
        announced,
        benchmark,
        # The benchmark's cases are never measured, so no measurement's version applies to its Alerts.
        measured=None if symbol == BENCHMARK else measured,
        as_of=as_of,
    )
    return records, announced, found


async def past_surge_days(session: AsyncSession, symbol: str, as_of: datetime) -> tuple[date, ...]:
    """The days before `as_of`'s of the stock's past hits of Volume surge, newest first, as
    its Report lists them."""
    *_, hits = await trigger_history(session, VOLUME_SURGE, symbol, as_of)
    return tuple(sorted((hit.day for hit in hits if hit.day < eastern_day(as_of)), reverse=True))
