"""GET /v1/chains/{underlying} and /v1/open-interest/{underlying}: one underlying for one
session, with the fetch record that explains it.
"""

from datetime import date
from typing import Any

from fastapi import APIRouter, HTTPException

from rs_domain import ChainFetchRecord
from rs_query import Chain, SettledOpenInterest, chain, settled_open_interest
from rs_serve.api import DatabaseSession, Envelope, ErrorBody, Meta, Ticker

router = APIRouter()


class SessionMeta(Meta):
    session_date: date


def _meta(fetch: ChainFetchRecord) -> SessionMeta:
    return SessionMeta(as_of=fetch.fetched_at, session_date=fetch.session_date)


def _not_found(description: str) -> dict[int | str, dict[str, Any]]:
    return {404: {"model": ErrorBody, "description": description}}


def _no_record(what: str, underlying: str, session_date: date | None) -> HTTPException:
    asked = f" for session {session_date}" if session_date else ""
    return HTTPException(404, f"no {what} fetch recorded for {underlying}{asked}")


@router.get("/chains/{underlying}", responses=_not_found("No evening chain fetch recorded"))
async def get_chain(
    underlying: Ticker, session: DatabaseSession, session_date: date | None = None
) -> Envelope[Chain, SessionMeta]:
    """One underlying's option chain as the evening pass of a session stored it.

    An omitted `session_date` is the latest one with a fetch recorded for the underlying.
    `data.fetch.status` says how the fetch ended: `ok` has contracts, `empty` means there
    are none, and `rejected` or `failed` is a Tombstone, which means "no observation",
    never zero. `iv` is in percent. Open interest is not here, because Schwab's evening
    chains carry wrong zeros for it: read `/v1/open-interest/{underlying}`.
    """
    read = await chain(session, underlying, session_date)
    if read is None:
        raise _no_record("evening chain", underlying, session_date)
    return Envelope(data=read, meta=_meta(read.fetch))


@router.get("/open-interest/{underlying}", responses=_not_found("No morning open-interest fetch recorded"))
async def get_open_interest(
    underlying: Ticker, session: DatabaseSession, session_date: date | None = None
) -> Envelope[SettledOpenInterest, SessionMeta]:
    """One underlying's open interest per contract, as settled on the morning after a session.

    `session_date` is the session whose trading was settled, not the morning it was read;
    omitted, it is the latest one with a fetch recorded for the underlying.
    `data.fetch.status` says how the fetch ended: `ok` has rows, `empty` means there are no
    contracts, and `rejected` or `failed` is a Tombstone, which means "no observation",
    never zero.
    """
    read = await settled_open_interest(session, underlying, session_date)
    if read is None:
        raise _no_record("morning open-interest", underlying, session_date)
    return Envelope(data=read, meta=_meta(read.fetch))
