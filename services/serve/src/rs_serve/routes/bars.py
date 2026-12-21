"""GET /v1/bars/{symbol}: daily bars over a session range."""

from datetime import date

from fastapi import APIRouter, HTTPException

from rs_domain import StoredDailyBar
from rs_query import daily_bars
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


class BarsMeta(Meta):
    start: date
    end: date


@router.get("/bars/{symbol}", responses={404: {"model": ErrorBody, "description": "No bars stored"}})
async def get_daily_bars(
    symbol: Ticker, session: DatabaseSession, start: date | None = None, end: date | None = None
) -> Envelope[tuple[StoredDailyBar, ...], BarsMeta]:
    """Stored daily bars with a session date from `start` through `end`, oldest first.

    An omitted `end` is the latest stored session; an omitted `start` is the latest
    stored session up to `end`, so it returns that one bar. `adjusted` says whether a
    bar was split-adjusted when it was fetched.
    """
    reject_reversed_range(start, end)
    read = await daily_bars(session, symbol, start, end)
    if read is None:
        raise HTTPException(404, f"no daily bars stored for {symbol}{asked_range(start, end)}")
    return Envelope(
        data=read.bars,
        meta=BarsMeta(as_of=max(bar.fetched_at for bar in read.bars), start=read.start, end=read.end),
    )
