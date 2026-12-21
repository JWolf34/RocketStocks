"""What every /v1 route shares: its parameters, its database session and the
`data` plus `meta` envelope.
"""

from collections.abc import AsyncIterator
from typing import Annotated

from fastapi import Depends, Request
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
