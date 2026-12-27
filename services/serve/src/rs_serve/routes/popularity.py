"""GET /v1/popularity/{ticker}: Popularity snapshots over a time range."""

from fastapi import APIRouter, HTTPException

from rs_domain import PopularitySnapshot, UtcDatetime
from rs_query import popularity_history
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


class PopularityMeta(Meta):
    start: UtcDatetime
    end: UtcDatetime


@router.get(
    "/popularity/{ticker}",
    responses={404: {"model": ErrorBody, "description": "No Popularity snapshots stored"}},
)
async def get_popularity(
    ticker: Ticker,
    session: DatabaseSession,
    start: UtcDatetime | None = None,
    end: UtcDatetime | None = None,
) -> Envelope[tuple[PopularitySnapshot, ...], PopularityMeta]:
    """Stored Popularity snapshots polled from `start` through `end`, oldest first.

    Both are UTC times such as `2026-07-06T14:00:00Z`. An omitted `end` is the ticker's
    latest stored poll; an omitted `start` is the latest stored poll up to `end`, so it
    returns that one snapshot. `origin` says whether a snapshot was polled live or
    imported. A 24-hour-ago value or `upvotes` that was never reported is null, not zero.
    """
    reject_reversed_range(start, end)
    read = await popularity_history(session, ticker, start, end)
    if read is None:
        raise HTTPException(404, f"no Popularity snapshots stored for {ticker}{asked_range(start, end)}")
    return Envelope(
        data=read.snapshots,
        meta=PopularityMeta(
            as_of=max(snapshot.fetched_at for snapshot in read.snapshots),
            start=read.start,
            end=read.end,
        ),
    )
