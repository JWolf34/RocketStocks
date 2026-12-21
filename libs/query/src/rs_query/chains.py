"""Chain and open-interest reads, each with the fetch record that explains it."""

from datetime import date

from pydantic import BaseModel, ConfigDict
from sqlalchemy.ext.asyncio import AsyncSession

from rs_domain import ChainFetchRecord, ChainPass, OpenInterest, OptionContract
from rs_persistence import ChainRepository


class Chain(BaseModel):
    """One underlying's chain for one session, as the evening pass left it.

    A `fetch.status` of `ok` or `empty` is an observation; `rejected` or `failed` is a
    Tombstone, so there are no contracts because nothing was observed.
    """

    model_config = ConfigDict(frozen=True)

    fetch: ChainFetchRecord
    contracts: tuple[OptionContract, ...]


class SettledOpenInterest(BaseModel):
    """One underlying's open interest for the session the morning pass settled.

    A `fetch.status` of `ok` or `empty` is an observation; `rejected` or `failed` is a
    Tombstone, so there are no rows because nothing was observed.
    """

    model_config = ConfigDict(frozen=True)

    fetch: ChainFetchRecord
    open_interest: tuple[OpenInterest, ...]


async def chain(session: AsyncSession, underlying: str, session_date: date | None = None) -> Chain | None:
    """`underlying`'s chain for a session, ordered by expiry, strike and side; None when the
    evening pass has no record of it there.

    An omitted session is the latest one the evening pass has a record of it for.
    """
    record = await _fetch_record(session, ChainPass.EVENING, underlying, session_date)
    if record is None:
        return None
    contracts = await ChainRepository(session).contracts(record.session_date, underlying)
    return Chain(fetch=record, contracts=tuple(contracts))


async def settled_open_interest(
    session: AsyncSession, underlying: str, session_date: date | None = None
) -> SettledOpenInterest | None:
    """`underlying`'s settled open interest for a session, ordered by option symbol; None
    when the morning pass has no record of it there.

    An omitted session is the latest one the morning pass has a record of it for.
    """
    record = await _fetch_record(session, ChainPass.MORNING, underlying, session_date)
    if record is None:
        return None
    rows = await ChainRepository(session).open_interest(record.session_date, underlying)
    return SettledOpenInterest(fetch=record, open_interest=tuple(rows))


async def _fetch_record(
    session: AsyncSession, chain_pass: ChainPass, underlying: str, session_date: date | None
) -> ChainFetchRecord | None:
    repository = ChainRepository(session)
    if session_date is None:
        return await repository.latest_record(chain_pass, underlying)
    return await repository.record(session_date, chain_pass, underlying)
