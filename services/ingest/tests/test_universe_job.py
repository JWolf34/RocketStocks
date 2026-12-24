"""The registered universe_snapshot job: its schedule and how a night without a snapshot ends."""

from datetime import UTC, date, datetime, time, timedelta
from decimal import Decimal

import pytest

from rs_domain import (
    EASTERN,
    ClosedPosition,
    PaperFill,
    TradeSide,
    UniverseCounts,
    UniverseSnapshot,
)
from rs_ingest.cron import CronTable, Daily
from rs_ingest.jobs import Dependencies, register_jobs
from rs_ingest.rate_limit import RateLimiter
from rs_observability import HealthTracker, QuietFailure
from rs_persistence import (
    PaperNoticeRepository,
    PaperTradeRepository,
    UniverseRepository,
)
from rs_sources import ExchangeCalendar
from rs_sources.testing import (
    NASDAQ_LISTED_HEADER,
    OTHER_LISTED_HEADER,
    FakeDirectoryHost,
    cboe_file,
    listing_file,
    nasdaq_row,
    options_file,
    other_row,
)

# Monday 2026-10-19 20:30 ET, past the 20:00 give-up: a run makes one attempt and does not wait.
LATE_EVENING = datetime(2026, 10, 20, 0, 30, tzinfo=UTC)


class FixedClock:
    def now(self) -> datetime:
        return LATE_EVENING


class _NoSchwab:
    client = None


async def _trip(reason: str) -> None: ...


def _job(session_factory, host: FakeDirectoryHost):
    deps = Dependencies(
        session_factory=session_factory,
        db_url="postgresql+psycopg://ingest@db/rocketstocks",
        clock=FixedClock(),
        schwab=_NoSchwab(),  # type: ignore[arg-type]
        schwab_limiter=RateLimiter(6000),
        calendar=ExchangeCalendar(),
        http=host.client(),
        edgar_user_agent="RocketStocks test@example.com",
        trip_token_gate=_trip,
        health=HealthTracker("ingest"),
    )
    cron = CronTable()
    register_jobs(cron, deps)
    return next(job for job in cron if job.name == "universe_snapshot")


async def test_the_universe_snapshot_runs_each_evening_and_at_startup_without_schwab(session_factory):
    job = _job(session_factory, FakeDirectoryHost())

    assert job.schedule == Daily(time(18, 5), EASTERN)
    assert job.needs_schwab is False
    assert job.run_on_start is True
    # From 18:05 the wait lasts until 20:00 ET (115 minutes) before the downloads and the write.
    assert job.time_limit >= timedelta(minutes=115) + timedelta(minutes=15)


async def test_a_night_that_falls_back_pings_ops_and_fails_the_run_quietly_naming_a_missing_snapshot(
    session_factory, notices
):
    host = FakeDirectoryHost()
    host.statuses["nasdaqlisted.txt"] = 503

    with pytest.raises(QuietFailure, match="no Universe snapshot exists yet"):
        await _job(session_factory, host).run()

    assert notices == ["Nasdaq Trader is failing (nasdaqlisted.txt could not be read). See the ingest logs."]


async def test_a_fresh_snapshot_ends_the_run_normally_and_stores_it(session_factory, notices):
    host = FakeDirectoryHost()
    stamp = datetime(2026, 10, 19, 22, 1, tzinfo=UTC)
    host.bodies["nasdaqlisted.txt"] = listing_file(NASDAQ_LISTED_HEADER, [nasdaq_row("AAA")], stamp)
    host.bodies["otherlisted.txt"] = listing_file(OTHER_LISTED_HEADER, [other_row("BBB")], stamp)
    host.bodies["options.txt"] = options_file(["AAA"], stamp)
    host.bodies["cboe"] = cboe_file(["BBB"])

    await _job(session_factory, host).run()

    async with session_factory() as s:
        latest = await UniverseRepository(s).latest()
    assert latest is not None and latest.snapshot_date == date(2026, 10, 19)
    assert {x.symbol: x.optionable for x in latest.listings} == {"AAA": True, "BBB": True}
    assert notices == []


async def _holding_of_a_stock_missing_four_nights(session_factory, *players: int) -> None:
    bought = datetime(2026, 10, 9, 14, 0, tzinfo=UTC)
    async with session_factory() as s:
        repo = PaperTradeRepository(s)
        for player in players:
            request_id = await repo.request(player, "GONE", TradeSide.BUY, 10, bought)
            await repo.fill(
                PaperFill(
                    request_id=request_id,
                    player_id=player,
                    symbol="GONE",
                    side=TradeSide.BUY,
                    shares=10,
                    price=Decimal(20),
                    traded_at=bought,
                    filled_at=bought,
                )
            )
        for day in (13, 14, 15, 16):
            await UniverseRepository(s).save(
                UniverseSnapshot(
                    snapshot_date=date(2026, 10, day),
                    as_of=datetime(2026, 10, day, 22, 1, tzinfo=UTC),
                    counts=UniverseCounts(nasdaq_listed=1, other_listed=1, options_symbols=1, cboe_symbols=1),
                    optionable_carried=False,
                    listings=(),
                )
            )
        await s.commit()


def _tonights_files() -> FakeDirectoryHost:
    """Files that make tonight's snapshot, without GONE."""
    host = FakeDirectoryHost()
    stamp = datetime(2026, 10, 19, 22, 1, tzinfo=UTC)
    host.bodies["nasdaqlisted.txt"] = listing_file(NASDAQ_LISTED_HEADER, [nasdaq_row("AAA")], stamp)
    host.bodies["otherlisted.txt"] = listing_file(OTHER_LISTED_HEADER, [other_row("BBB")], stamp)
    host.bodies["options.txt"] = options_file(["AAA"], stamp)
    host.bodies["cboe"] = cboe_file(["BBB"])
    return host


async def _records(session_factory) -> dict:
    async with session_factory() as s:
        return await PaperTradeRepository(s).records_by_player()


async def test_the_nightly_job_closes_a_stock_on_its_fifth_missing_snapshot_once(session_factory, notices):
    await _holding_of_a_stock_missing_four_nights(session_factory, 7, 8)

    await _job(session_factory, _tonights_files()).run()
    await _job(session_factory, _tonights_files()).run()  # a rerun

    records = await _records(session_factory)
    for player in (7, 8):
        bought, closed = records[player]
        assert isinstance(closed, ClosedPosition)
        assert (closed.symbol, closed.shares, closed.price) == ("GONE", 10, Decimal(20))
    async with session_factory() as s:
        for player in (7, 8):
            assert len(await PaperNoticeRepository(s).since(player, datetime(2026, 1, 1, tzinfo=UTC))) == 1


async def test_a_night_with_no_snapshot_of_its_own_adds_no_missing_one(session_factory, notices):
    await _holding_of_a_stock_missing_four_nights(session_factory, 7)
    host = FakeDirectoryHost()
    host.statuses["nasdaqlisted.txt"] = 503

    with pytest.raises(QuietFailure):
        await _job(session_factory, host).run()

    assert len((await _records(session_factory))[7]) == 1
