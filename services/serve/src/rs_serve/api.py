"""What every /v1 route shares: its parameters, its database session and the
`data` plus `meta` envelope.
"""

from collections.abc import AsyncIterator
from datetime import date
from typing import Annotated

from fastapi import Depends, Request
from fastapi.exceptions import RequestValidationError
from pydantic import AfterValidator, BaseModel
from sqlalchemy.ext.asyncio import AsyncSession

from rs_domain import UtcDatetime


def _normalise_ticker(value: str) -> str:
    ticker = value.strip().upper()
    # No listing has one, and the database rejects a NUL byte with an error.
    if not ticker.isprintable():
        raise ValueError("not a ticker: it has unprintable characters")
    return ticker


# A ticker or symbol as the Universe spells it (class shares with a dot, `BRK.B`), in any case.
Ticker = Annotated[str, AfterValidator(_normalise_ticker)]


def reject_reversed_range[BoundT: date](start: BoundT | None, end: BoundT | None) -> None:
    """A 422 for `start` after `end`, in the shape of a malformed one, which is what the
    schema declares."""
    if start is not None and end is not None and start > end:
        raise RequestValidationError(
            [{"type": "value_error", "loc": ("query", "start"), "msg": "start must not be after end"}]
        )


def asked_range(start: date | None, end: date | None) -> str:
    """The requested bounds as the tail of a 404's reason."""
    return "".join(f" {word} {bound.isoformat()}" for word, bound in (("from", start), ("through", end)) if bound)


async def _database_session(request: Request) -> AsyncIterator[AsyncSession]:
    async with request.app.state.session_factory() as session:
        yield session


DatabaseSession = Annotated[AsyncSession, Depends(_database_session)]


class Meta(BaseModel):
    """`as_of` is when the returned data was true: its newest fetch time or its snapshot's As-of."""

    as_of: UtcDatetime


class Envelope[DataT, MetaT: Meta](BaseModel):
    data: DataT
    meta: MetaT


class ErrorBody(BaseModel):
    detail: str
