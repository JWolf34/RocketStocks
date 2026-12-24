"""Intraday reading reads, with the marks a stock has no reading for."""

from datetime import date, datetime, timedelta
from enum import StrEnum

from pydantic import BaseModel, ConfigDict
from sqlalchemy import exists, func, select
from sqlalchemy.ext.asyncio import AsyncSession

from rs_domain import (
    BENCHMARK,
    INTRADAY_POLL_MINUTES,
    IntradayPoll,
    IntradayReading,
    TradingCalendar,
    UtcDatetime,
    eastern_day,
    eastern_day_start,
    session_marks,
)
from rs_persistence import IntradayPollRow, IntradayReadingRow

# A mark with no poll record this long after it is missed; sooner, its poll may still be running.
_POLL_OVERDUE = timedelta(minutes=INTRADAY_POLL_MINUTES)


class GapReason(StrEnum):
    """Why a mark has no reading of a stock."""

    NO_POLL = "no_poll"
    NOT_READ = "not_read"


class ReadingGap(BaseModel):
    """A mark of a session the stock has no reading for: unobserved, never zero.
    `poll` is the record of that mark's poll, None when `reason` is `no_poll`."""

    model_config = ConfigDict(frozen=True)

    polled_at: UtcDatetime
    reason: GapReason
    poll: IntradayPoll | None = None


class IntradayReadings(BaseModel):
    """One stock's readings and gaps and the session range they were read over."""

    model_config = ConfigDict(frozen=True)

    start: date
    end: date
    readings: tuple[IntradayReading, ...]
    gaps: tuple[ReadingGap, ...]


async def intraday_readings(
    session: AsyncSession,
    calendar: TradingCalendar,
    symbol: str,
    now: datetime,
    start: date | None = None,
    end: date | None = None,
) -> IntradayReadings | None:
    """`symbol`'s readings of the sessions from `start` through `end`, oldest first, and a gap
    for every other mark of those sessions; None when no reading of `symbol` is stored at
    all, or the range holds neither a reading nor a gap.

    An omitted end is the session of the symbol's latest reading, or of the latest poll when
    the start is after that reading, so a stock not read since shows its gaps. An omitted
    start is the session of its latest reading up to the end. No mark before the first stored reading or
    poll of any stock is a gap, and none that is not yet due at `now`.
    """
    reading, poll = IntradayReadingRow, IntradayPollRow
    today = eastern_day(now)
    latest = select(func.max(reading.polled_at)).where(reading.symbol == symbol)
    newest = await session.scalar(latest)
    if newest is None:
        return None
    if end is None:
        end = eastern_day(newest)
        if start is not None and start > end:
            end = eastern_day(await session.scalar(select(func.max(poll.polled_at))) or newest)
    # Nothing is stored or due after today, and a later bound could overflow.
    last = min(end, today)
    before = eastern_day_start(last + timedelta(days=1))
    if start is None:
        up_to_end = await session.scalar(latest.where(reading.polled_at < before))
        if up_to_end is None:
            return None
        start = eastern_day(up_to_end)
    if start > last:
        return None
    since = eastern_day_start(start)

    # The polls first: one committing between the two reads must not make its stock look unread.
    polls = {
        row.polled_at: IntradayPoll.model_validate(row, from_attributes=True)
        for row in await session.scalars(select(poll).where(poll.polled_at >= since, poll.polled_at < before))
    }
    query = select(reading).where(reading.symbol == symbol, reading.polled_at >= since, reading.polled_at < before)
    readings = tuple(
        IntradayReading.model_validate(row, from_attributes=True)
        for row in await session.scalars(query.order_by(reading.polled_at))
    )

    # Where the stored data begins matters only to a range no poll precedes. Backfilled readings
    # reach further back than the polls do.
    begins = since
    if not await session.scalar(select(exists().where(poll.polled_at < since))):
        # LEAST ignores a NULL, so no polls leaves the first reading; there is one, or `newest` was None.
        firsts = (select(func.min(table.polled_at)).scalar_subquery() for table in (reading, poll))
        begins = await session.scalar(select(func.least(*firsts))) or since
    read_marks = {found.polled_at for found in readings}
    gaps = tuple(
        ReadingGap(polled_at=mark, reason=GapReason.NOT_READ if mark in polls else GapReason.NO_POLL, poll=polls.get(mark))
        for day in _sessions(calendar, max(start, eastern_day(begins)), last)
        for mark in session_marks(calendar, day)
        if mark >= begins and mark not in read_marks and (mark in polls or now >= mark + _POLL_OVERDUE)
    )
    if not readings and not gaps:
        return None
    return IntradayReadings(start=start, end=end, readings=readings, gaps=gaps)


async def latest_reading(session: AsyncSession, symbol: str, as_of: datetime) -> IntradayReading | None:
    """`symbol`'s latest reading at or before `as_of`, of `as_of`'s Eastern day; None with none."""
    reading = IntradayReadingRow
    found = await session.scalar(
        select(reading)
        .where(
            reading.symbol == symbol,
            reading.polled_at >= eastern_day_start(eastern_day(as_of)),
            reading.polled_at <= as_of,
        )
        .order_by(reading.polled_at.desc())
        .limit(1)
    )
    return None if found is None else IntradayReading.model_validate(found, from_attributes=True)


async def readings_begin(session: AsyncSession, as_of: datetime) -> datetime | None:
    """The first mark up to `as_of` with stored readings, backfilled or live; None with none.
    Told by the benchmark, which every poll and backfill reads: the first reading of any stock
    at all would take a scan of compressed chunks."""
    reading = IntradayReadingRow
    return await session.scalar(
        select(func.min(reading.polled_at)).where(reading.symbol == BENCHMARK, reading.polled_at <= as_of)
    )


async def polled_on_day(session: AsyncSession, as_of: datetime) -> bool:
    """Whether a poll of `as_of`'s Eastern day, at or before `as_of`, is recorded."""
    poll = IntradayPollRow
    start = eastern_day_start(eastern_day(as_of))
    return bool(await session.scalar(select(exists().where(poll.polled_at >= start, poll.polled_at <= as_of))))


def _sessions(calendar: TradingCalendar, first: date, last: date) -> tuple[date, ...]:
    return tuple(calendar.sessions_in_range(first, last)) if first <= last else ()
