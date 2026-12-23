"""Chain and open-interest reads, each with the fetch record that explains it."""

from collections.abc import Sequence
from datetime import date, datetime

from pydantic import BaseModel, ConfigDict
from sqlalchemy import func, select
from sqlalchemy.ext.asyncio import AsyncSession

from rs_domain import (
    ChainFetchRecord,
    ChainPass,
    FetchStatus,
    OpenInterest,
    OptionContract,
)
from rs_persistence import ChainFetchRow, ChainRepository, OptionContractRow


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


class EveningSession(BaseModel):
    """One session's evening fetch of one underlying, and the contracts it saw traded: None
    for a Tombstone, which observed nothing."""

    model_config = ConfigDict(frozen=True)

    session_date: date
    contracts_traded: int | None


async def evening_sessions(
    session: AsyncSession, underlying: str, as_of: datetime, *, limit: int
) -> tuple[EveningSession, ...]:
    """The latest `limit` sessions the evening pass had a record of `underlying` for by
    `as_of`, Tombstones included, newest first."""
    fetches = (
        await session.execute(
            select(ChainFetchRow.session_date, ChainFetchRow.status)
            .where(
                ChainFetchRow.chain_pass == ChainPass.EVENING.value,
                ChainFetchRow.underlying == underlying,
                ChainFetchRow.fetched_at <= as_of,
            )
            .order_by(ChainFetchRow.session_date.desc())
            .limit(limit)
        )
    ).all()
    if not fetches:
        return ()
    traded = await _contracts_traded(session, underlying, [day for day, _ in fetches])
    observed = {FetchStatus.OK.value, FetchStatus.EMPTY.value}
    return tuple(
        EveningSession(session_date=day, contracts_traded=traded.get(day, 0) if status in observed else None)
        for day, status in fetches
    )


async def settled_open_interest_as_of(
    session: AsyncSession, underlying: str, session_date: date, as_of: datetime
) -> tuple[OpenInterest, ...] | None:
    """The open interest the morning pass settled for `session_date`, if it had by `as_of`;
    None until it has, and when it observed no contracts."""
    settled = await settled_open_interest(session, underlying, session_date)
    if settled is None or settled.fetch.status is not FetchStatus.OK or settled.fetch.fetched_at > as_of:
        return None
    return settled.open_interest


async def _contracts_traded(session: AsyncSession, underlying: str, days: Sequence[date]) -> dict[date, int]:
    rows = await session.execute(
        select(OptionContractRow.session_date, func.sum(OptionContractRow.volume))
        .where(
            OptionContractRow.underlying == underlying,
            # The range lets the planner leave out whole chunks.
            OptionContractRow.session_date.between(min(days), max(days)),
            OptionContractRow.session_date.in_(days),
        )
        .group_by(OptionContractRow.session_date)
    )
    return {day: int(total) for day, total in rows}


async def _fetch_record(
    session: AsyncSession, chain_pass: ChainPass, underlying: str, session_date: date | None
) -> ChainFetchRecord | None:
    repository = ChainRepository(session)
    if session_date is None:
        return await repository.latest_record(chain_pass, underlying)
    return await repository.record(session_date, chain_pass, underlying)
