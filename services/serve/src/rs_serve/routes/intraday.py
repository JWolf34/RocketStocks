"""GET /v1/intraday-readings/{symbol}: intraday readings over a session range."""

from datetime import date

from fastapi import APIRouter, HTTPException, Request
from pydantic import BaseModel

from rs_domain import IntradayReading
from rs_query import ReadingGap, intraday_readings
from rs_serve.api import (
    DatabaseSession,
    Envelope,
    ErrorBody,
    Meta,
    Ticker,
    asked_range,
    reject_reversed_range,
)

router = APIRouter()


class IntradayData(BaseModel):
    readings: tuple[IntradayReading, ...]
    gaps: tuple[ReadingGap, ...]


class IntradayMeta(Meta):
    start: date
    end: date


@router.get(
    "/intraday-readings/{symbol}",
    responses={404: {"model": ErrorBody, "description": "No intraday readings stored"}},
)
async def get_intraday_readings(
    request: Request,
    symbol: Ticker,
    session: DatabaseSession,
    start: date | None = None,
    end: date | None = None,
) -> Envelope[IntradayData, IntradayMeta]:
    """Stored 15-minute readings of the sessions from `start` through `end`, oldest first.

    Both are Eastern session dates. An omitted `end` is the session of the symbol's latest
    reading, or of the latest poll when `start` is after that reading. An omitted `start` is
    the session of its latest reading up to `end`, so with neither it returns that one
    session.

    `polled_at` is the 15-minute mark, `volume` the shares traded so far that day and
    `quote_time` when the price was true. `origin` says whether a reading was polled `live`
    or `backfilled` from five-minute bars.

    `volume` is what the source said. Five-minute bars hold less than the daily bar, so a
    backfilled reading also carries `volume_scale`: that day's daily bar volume over its
    five-minute total. `volume` times `volume_scale` is then an estimate of the real count,
    never a count itself. `volume_scale` is null on a live reading, whose `volume` is the real
    count, and on a backfilled reading that could not be scaled (no daily bar, no volume or a
    suspected split).

    `data.gaps` lists every other mark of those sessions, which means "no observation",
    never zero. `not_read` is a mark that was polled without a reading of this stock: its
    quote failed, the source did not know it or it was not in the Universe; `poll` counts
    how many stocks that poll asked, read and failed. `no_poll` is a mark with no poll
    record: the poll was missed or its token was dead, or it predates polling and was not
    backfilled. A mark from the last 15 minutes is left out until it is polled, and marks
    before the first stored data of any stock are not listed.

    `meta.as_of` is the newest `quote_time` returned, or the newest gap when there are no
    readings.
    """
    reject_reversed_range(start, end)
    state = request.app.state
    read = await intraday_readings(session, state.calendar, symbol, state.clock.now(), start, end)
    if read is None:
        raise HTTPException(404, f"no intraday readings stored for {symbol}{asked_range(start, end)}")
    # A read holds a reading or a gap, so one of the two has a newest time.
    as_of = (
        max(reading.quote_time for reading in read.readings)
        if read.readings
        else max(gap.poll.completed_at if gap.poll else gap.polled_at for gap in read.gaps)
    )
    return Envelope(
        data=IntradayData(readings=read.readings, gaps=read.gaps),
        meta=IntradayMeta(as_of=as_of, start=read.start, end=read.end),
    )
