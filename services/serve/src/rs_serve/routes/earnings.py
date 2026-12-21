"""GET /v1/earnings/{ticker}: one snapshot's earnings calendar rows for a ticker."""

from datetime import date

from fastapi import APIRouter, HTTPException

from rs_domain import StoredEarnings
from rs_query import ticker_earnings
from rs_serve.api import DatabaseSession, Envelope, ErrorBody, Meta, Ticker

router = APIRouter()


class EarningsMeta(Meta):
    snapshot_date: date


@router.get("/earnings/{ticker}", responses={404: {"model": ErrorBody, "description": "No earnings snapshot"}})
async def get_earnings(
    ticker: Ticker, session: DatabaseSession, snapshot_date: date | None = None
) -> Envelope[tuple[StoredEarnings, ...], EarningsMeta]:
    """The ticker's rows in one stored snapshot of the earnings calendar, by report date.

    A snapshot records what the calendar said on `snapshot_date`; nothing is estimated.
    An omitted `snapshot_date` reads the latest nightly snapshot alone. `origin` says whether
    a row came from a nightly snapshot or the one-time backfill of history.
    `fiscal_quarter` is the month the quarter ends (`YYYY-MM`), `surprise_pct` is a
    percent, and a value the calendar did not have is null.
    """
    read = await ticker_earnings(session, ticker, snapshot_date)
    if read is None:
        raise HTTPException(404, "no earnings snapshot")
    return Envelope(
        data=read.rows,
        meta=EarningsMeta(as_of=max(row.fetched_at for row in read.rows), snapshot_date=read.snapshot_date),
    )
