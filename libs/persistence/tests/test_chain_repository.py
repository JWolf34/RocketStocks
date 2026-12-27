"""ChainRepository: a chain and its fetch record stored together, write-once, nulls kept as nulls."""

from datetime import UTC, date, datetime

import pytest
from sqlalchemy import func, select, text

from rs_domain import (
    ChainFetchRecord,
    ChainPass,
    FetchStatus,
    OpenInterest,
    OptionContract,
    QuotedContract,
    UniverseCounts,
    UniverseListing,
    UniverseSnapshot,
)
from rs_persistence import (
    ChainFetchRow,
    ChainRepository,
    OptionContractRow,
    OptionOpenInterestRow,
    UniverseRepository,
)

NIGHT = date(2026, 11, 9)
FETCHED = datetime(2026, 11, 9, 23, 30, tzinfo=UTC)


def _contract(underlying: str = "AAA", strike: float = 100.0, put_call: str = "C", **overrides) -> QuotedContract:
    fields = {
        "underlying": underlying,
        "option_symbol": f"{underlying:<6}261120{put_call}{int(strike * 1000):08d}",
        "expiry": date(2026, 11, 20),
        "strike": strike,
        "put_call": put_call,
        "bid": 1.1,
        "ask": 1.2,
        "last": 1.15,
        "mark": 1.15,
        "bid_size": 10,
        "ask_size": 12,
        "last_size": 1,
        "volume": 250,
        "open_interest": 4_000,
        "quote_time": datetime(2026, 11, 9, 21, 0, tzinfo=UTC),
        "trade_time": datetime(2026, 11, 9, 20, 59, tzinfo=UTC),
        "iv": 31.5,
        "delta": 0.5,
        "gamma": 0.04,
        "theta": -0.05,
        "vega": 0.1,
        "rho": 0.01,
        "underlying_price": 99.5,
        "multiplier": 100,
        "expiration_type": "R",
        "non_standard": False,
    }
    return QuotedContract(**(fields | overrides))


def _record(underlying: str = "AAA", status: FetchStatus = FetchStatus.OK, count: int = 0, **overrides):
    fields = {
        "session_date": NIGHT,
        "chain_pass": ChainPass.EVENING,
        "underlying": underlying,
        "status": status,
        "attempts": 1,
        "contract_count": count,
        "fetched_at": FETCHED,
    }
    return ChainFetchRecord(**(fields | overrides))


def _as_stored(chain: list[QuotedContract]) -> list[OptionContract]:
    """The contracts as they read back: without the open interest they were quoted with."""
    return [OptionContract.model_validate(c.model_dump(exclude={"open_interest"})) for c in chain]


async def _store(session_factory, record, contracts=()) -> bool:
    async with session_factory() as s:
        stored = await ChainRepository(s).store(record, contracts)
        await s.commit()
    return stored


async def test_a_chain_round_trips_with_its_nulls_and_its_record(session_factory):
    chain = [
        _contract(strike=100.0),
        _contract(strike=100.0, put_call="P", iv=None, delta=None, quote_time=None, trade_time=None),
        _contract(strike=105.0, underlying_price=None, multiplier=None, expiration_type=None, non_standard=None),
    ]
    record = _record(count=3)

    assert await _store(session_factory, record, chain) is True

    async with session_factory() as s:
        repo = ChainRepository(s)
        assert await repo.contracts(NIGHT, "AAA") == _as_stored(chain)
        assert await repo.record(NIGHT, ChainPass.EVENING, "AAA") == record
        assert await repo.record(NIGHT, ChainPass.MORNING, "AAA") is None


async def test_an_underlying_is_stored_once_per_pass_and_session(session_factory):
    assert await _store(session_factory, _record(count=1), [_contract()]) is True

    again = await _store(session_factory, _record(count=1, attempts=2), [_contract(bid=9.0)])

    assert again is False
    async with session_factory() as s:
        [kept] = await ChainRepository(s).contracts(NIGHT, "AAA")
        assert kept.bid == 1.1
        assert (await ChainRepository(s).record(NIGHT, ChainPass.EVENING, "AAA")).attempts == 1
        assert await s.scalar(select(func.count()).select_from(OptionContractRow)) == 1

    morning = _record(status=FetchStatus.FAILED, chain_pass=ChainPass.MORNING)
    assert await _store(session_factory, morning) is True


async def test_a_tombstone_and_an_empty_chain_are_records_without_contract_rows(session_factory):
    await _store(session_factory, _record("BAD", FetchStatus.FAILED, attempts=3))
    await _store(session_factory, _record("REJ", FetchStatus.REJECTED))
    await _store(session_factory, _record("EMP", FetchStatus.EMPTY))
    await _store(session_factory, _record("AAA", count=1), [_contract()])

    async with session_factory() as s:
        repo = ChainRepository(s)
        assert await s.scalar(select(func.count()).select_from(OptionContractRow)) == 1
        assert (await repo.record(NIGHT, ChainPass.EVENING, "BAD")).status is FetchStatus.FAILED
        assert (await repo.record(NIGHT, ChainPass.EVENING, "REJ")).status is FetchStatus.REJECTED
        assert (await repo.record(NIGHT, ChainPass.EVENING, "EMP")).status is FetchStatus.EMPTY
        assert await repo.contracts(NIGHT, "BAD") == []
        assert await repo.recorded_underlyings(NIGHT, ChainPass.EVENING) == {"AAA", "BAD", "REJ", "EMP"}
        assert await repo.recorded_underlyings(NIGHT, ChainPass.MORNING) == set()
        assert await repo.recorded_underlyings(date(2026, 11, 10), ChainPass.EVENING) == set()


async def test_a_record_and_its_contracts_must_agree(session_factory):
    async with session_factory() as s:
        repo = ChainRepository(s)
        with pytest.raises(ValueError, match="counts 2, got 1"):
            await repo.store(_record(count=2), [_contract()])
        with pytest.raises(ValueError, match="another underlying"):
            await repo.store(_record(count=1), [_contract("BBB")])
        assert await s.scalar(select(func.count()).select_from(ChainFetchRow)) == 0


async def test_a_chain_larger_than_one_insert_statement_is_stored_whole(session_factory):
    chain = [_contract(strike=float(strike)) for strike in range(1, 3501)]

    await _store(session_factory, _record(count=len(chain)), chain)

    async with session_factory() as s:
        assert await s.scalar(select(func.count()).select_from(OptionContractRow)) == 3500


async def test_a_chunk_of_stored_contracts_compresses_and_reads_back(session_factory):
    chain = [_contract(strike=100.0), _contract(strike=100.0, put_call="P")]
    await _store(session_factory, _record(count=2), chain)

    async with session_factory() as s:
        chunk = await s.scalar(text("SELECT show_chunks('option_contract')::text LIMIT 1"))
        await s.execute(text(f"SELECT compress_chunk('{chunk}')"))
        assert await ChainRepository(s).contracts(NIGHT, "AAA") == _as_stored(chain)
        await s.rollback()


async def test_only_the_evening_pass_stores_contract_rows(session_factory):
    async with session_factory() as s:
        with pytest.raises(ValueError, match="only the evening pass"):
            await ChainRepository(s).store(_record(count=1, chain_pass=ChainPass.MORNING), [_contract()])


async def test_contracts_that_tie_on_expiry_strike_and_side_read_back_in_option_symbol_order(session_factory):
    adjusted = _contract(option_symbol="AAA1  261120C00100000")
    standard = _contract()
    await _store(session_factory, _record(count=2), [adjusted, standard])

    async with session_factory() as s:
        got = await ChainRepository(s).contracts(NIGHT, "AAA")

    assert [c.option_symbol for c in got] == sorted([adjusted.option_symbol, standard.option_symbol])


def _interest(underlying: str = "AAA", symbol: str = "AAA   261120C00100000", open_interest: int = 4_000) -> OpenInterest:
    return OpenInterest(underlying=underlying, option_symbol=symbol, open_interest=open_interest)


def _morning(underlying: str = "AAA", status: FetchStatus = FetchStatus.OK, count: int = 0, **overrides):
    return _record(underlying, status, count, chain_pass=ChainPass.MORNING, **overrides)


async def _store_morning(session_factory, record, interest=()) -> bool:
    async with session_factory() as s:
        stored = await ChainRepository(s).store_open_interest(record, interest)
        await s.commit()
    return stored


def test_open_interest_is_taken_from_a_contract_and_keeps_nothing_else():
    assert OpenInterest.of(_contract(open_interest=77)) == _interest(open_interest=77, symbol=_contract().option_symbol)


async def test_the_morning_stores_open_interest_with_its_record_and_no_contract_rows(session_factory):
    rows = [_interest(symbol="AAA   261120C00100000", open_interest=0), _interest(symbol="AAA   261120P00100000")]
    record = _morning(count=2)

    assert await _store_morning(session_factory, record, rows) is True

    async with session_factory() as s:
        repo = ChainRepository(s)
        assert await repo.open_interest(NIGHT, "AAA") == rows
        assert await repo.record(NIGHT, ChainPass.MORNING, "AAA") == record
        assert await repo.record(NIGHT, ChainPass.EVENING, "AAA") is None
        assert await s.scalar(select(func.count()).select_from(OptionContractRow)) == 0
        assert await repo.open_interest(date(2026, 11, 10), "AAA") == []


async def test_the_morning_stores_an_underlying_once_per_session_and_beside_the_evening(session_factory):
    await _store(session_factory, _record(count=1), [_contract()])
    assert await _store_morning(session_factory, _morning(count=1), [_interest()]) is True

    again = await _store_morning(session_factory, _morning(count=1, attempts=2), [_interest(open_interest=9)])

    assert again is False
    async with session_factory() as s:
        [kept] = await ChainRepository(s).open_interest(NIGHT, "AAA")
        assert kept.open_interest == 4_000
        assert await s.scalar(select(func.count()).select_from(OptionOpenInterestRow)) == 1
        assert await s.scalar(select(func.count()).select_from(OptionContractRow)) == 1


async def test_a_morning_tombstone_and_an_empty_chain_have_no_open_interest_rows(session_factory):
    await _store_morning(session_factory, _morning("BAD", FetchStatus.FAILED, attempts=3))
    await _store_morning(session_factory, _morning("EMP", FetchStatus.EMPTY))

    async with session_factory() as s:
        repo = ChainRepository(s)
        assert await s.scalar(select(func.count()).select_from(OptionOpenInterestRow)) == 0
        assert await repo.recorded_underlyings(NIGHT, ChainPass.MORNING) == {"BAD", "EMP"}
        assert await repo.recorded_underlyings(NIGHT, ChainPass.EVENING) == set()


async def test_the_morning_record_and_its_open_interest_must_agree(session_factory):
    async with session_factory() as s:
        repo = ChainRepository(s)
        with pytest.raises(ValueError, match="counts 2, got 1"):
            await repo.store_open_interest(_morning(count=2), [_interest()])
        with pytest.raises(ValueError, match="another underlying"):
            await repo.store_open_interest(_morning(count=1), [_interest("BBB")])
        with pytest.raises(ValueError, match="only the morning pass"):
            await repo.store_open_interest(_record(count=1), [_interest()])
        assert await s.scalar(select(func.count()).select_from(ChainFetchRow)) == 0


async def test_open_interest_larger_than_one_insert_statement_is_stored_whole(session_factory):
    rows = [_interest(symbol=f"AAA{n:06d}") for n in range(12_001)]

    await _store_morning(session_factory, _morning(count=len(rows)), rows)

    async with session_factory() as s:
        assert await s.scalar(select(func.count()).select_from(OptionOpenInterestRow)) == 12_001


async def test_a_chunk_of_open_interest_compresses_and_reads_back(session_factory):
    rows = [_interest(symbol="AAA   261120C00100000"), _interest(symbol="AAA   261120P00100000", open_interest=5)]
    await _store_morning(session_factory, _morning(count=2), rows)

    async with session_factory() as s:
        chunk = await s.scalar(text("SELECT show_chunks('option_open_interest')::text LIMIT 1"))
        await s.execute(text(f"SELECT compress_chunk('{chunk}')"))
        assert await ChainRepository(s).open_interest(NIGHT, "AAA") == rows
        await s.rollback()


# --- Tombstones for what an earlier session left unrecorded ------------------------------------------

# The next session's evening, when it Tombstones what NIGHT left unrecorded.
LATER = datetime(2026, 11, 10, 23, 5, tzinfo=UTC)


async def _universe(session_factory, day: date, optionable: tuple[str, ...], others: tuple[str, ...] = ()) -> None:
    listings = tuple(
        UniverseListing(
            symbol=symbol,
            security_name=f"{symbol} Inc.",
            exchange="Q",
            etf=False,
            financial_status="N",
            cqs_symbol=None,
            nasdaq_symbol=None,
            optionable=symbol in optionable,
        )
        for symbol in (*optionable, *others)
    )
    snapshot = UniverseSnapshot(
        snapshot_date=day,
        as_of=FETCHED,
        counts=UniverseCounts(nasdaq_listed=len(listings), other_listed=0, options_symbols=0, cboe_symbols=0),
        optionable_carried=False,
        listings=listings,
    )
    async with session_factory() as s:
        await UniverseRepository(s).save(snapshot)
        await s.commit()


async def _tombstone(session_factory, chain_pass: ChainPass = ChainPass.EVENING) -> list[str]:
    async with session_factory() as s:
        written = await ChainRepository(s).tombstone_unrecorded(NIGHT, chain_pass, NIGHT, LATER)
        await s.commit()
    return written


async def test_every_unrecorded_optionable_listing_gets_a_tombstone_with_no_attempts(session_factory):
    await _universe(session_factory, NIGHT, ("AAA", "BBB", "CCC", "DDD"), others=("PLAIN",))
    await _store(session_factory, _record("AAA", FetchStatus.EMPTY))
    await _store(session_factory, _record("BBB", FetchStatus.REJECTED))

    assert await _tombstone(session_factory) == ["CCC", "DDD"]

    async with session_factory() as s:
        repo = ChainRepository(s)
        assert await repo.recorded_underlyings(NIGHT, ChainPass.EVENING) == {"AAA", "BBB", "CCC", "DDD"}
        tombstone = await repo.record(NIGHT, ChainPass.EVENING, "CCC")
        kept = await repo.record(NIGHT, ChainPass.EVENING, "AAA")
        # The other pass of the session is its own.
        assert await repo.recorded_underlyings(NIGHT, ChainPass.MORNING) == set()
    assert tombstone == ChainFetchRecord(
        session_date=NIGHT,
        chain_pass=ChainPass.EVENING,
        underlying="CCC",
        status=FetchStatus.FAILED,
        attempts=0,
        contract_count=0,
        fetched_at=LATER,
    )
    assert kept is not None and (kept.status, kept.fetched_at) == (FetchStatus.EMPTY, FETCHED)


async def test_tombstoning_again_writes_nothing(session_factory):
    await _universe(session_factory, NIGHT, ("AAA", "BBB"))

    assert await _tombstone(session_factory, ChainPass.MORNING) == ["AAA", "BBB"]
    assert await _tombstone(session_factory, ChainPass.MORNING) == []


async def test_a_realistic_roster_is_tombstoned_in_one_statement(session_factory):
    symbols = tuple(f"S{n:04d}" for n in range(6_000))
    await _universe(session_factory, NIGHT, symbols)

    assert len(await _tombstone(session_factory)) == 6_000


async def test_the_first_session_of_a_pass_is_its_earliest_record(session_factory):
    async with session_factory() as s:
        assert await ChainRepository(s).first_session(ChainPass.EVENING) is None
    await _store(session_factory, _record("AAA", FetchStatus.EMPTY, session_date=date(2026, 11, 10)))
    await _store(session_factory, _record("AAA", FetchStatus.FAILED, session_date=NIGHT))
    await _store_morning(session_factory, _morning("AAA", FetchStatus.EMPTY, session_date=date(2026, 11, 6)))

    async with session_factory() as s:
        assert await ChainRepository(s).first_session(ChainPass.EVENING) == NIGHT
        assert await ChainRepository(s).first_session(ChainPass.MORNING) == date(2026, 11, 6)


async def test_the_latest_record_is_the_latest_session_of_that_pass_and_underlying(session_factory):
    await _store(session_factory, _record("AAA", FetchStatus.EMPTY, session_date=date(2026, 11, 6)))
    await _store(session_factory, _record("AAA", FetchStatus.FAILED, session_date=date(2026, 11, 10)))
    await _store(session_factory, _record("BBB", FetchStatus.EMPTY, session_date=date(2026, 11, 11)))
    await _store_morning(session_factory, _morning("AAA", FetchStatus.EMPTY, session_date=date(2026, 11, 12)))

    async with session_factory() as s:
        latest = await ChainRepository(s).latest_record(ChainPass.EVENING, "AAA")
        assert latest == _record("AAA", FetchStatus.FAILED, session_date=date(2026, 11, 10))
        assert await ChainRepository(s).latest_record(ChainPass.EVENING, "ZZZ") is None
