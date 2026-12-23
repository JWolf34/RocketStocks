"""The command over a real migrated database: what it refuses, and the plan it draws."""

import asyncio
from datetime import UTC, date, datetime

import pytest

from rs_domain import UniverseCounts, UniverseListing, UniverseSnapshot
from rs_ingest.tools.volume_probe import cli
from rs_ingest.tools.volume_probe.store import VolumeProbeDir
from rs_persistence import (
    SchwabTokenStore,
    UniverseRepository,
    build_engine,
    build_session_factory,
)
from rs_persistence.testing import migrated_db_url  # noqa: F401

TOKEN = {"creation_timestamp": 1, "token": {"access_token": "a", "refresh_token": "r"}}


class FixedClock:
    def __init__(self, now: datetime) -> None:
        self._now = now

    def now(self) -> datetime:
        return self._now


class Client:
    def set_timeout(self, timeout: object) -> None:
        pass

    async def get_quote(self, symbol: str) -> object:
        return type("Response", (), {"status_code": 200})()


@pytest.fixture
def environment(migrated_db_url, monkeypatch, tmp_path):  # noqa: F811 - the fixture imported above
    monkeypatch.chdir(tmp_path)
    monkeypatch.setenv("RS_DB_URL", migrated_db_url)
    monkeypatch.setenv("SCHWAB_API_KEY", "key")
    monkeypatch.setenv("SCHWAB_API_SECRET", "secret")
    monkeypatch.setenv("RS_EDGAR_USER_AGENT", "test test@example.com")
    return migrated_db_url


def listing(symbol: str, name: str, *, etf: bool = False) -> UniverseListing:
    return UniverseListing(
        symbol=symbol,
        security_name=name,
        exchange="Q",
        etf=etf,
        financial_status=None,
        cqs_symbol=None,
        nasdaq_symbol=None,
        optionable=False,
    )


async def seed(url: str) -> None:
    engine = build_engine(url)
    sessions = build_session_factory(engine)
    await SchwabTokenStore(sessions).save(TOKEN)
    async with sessions() as session:
        await UniverseRepository(session).save(
            UniverseSnapshot(
                snapshot_date=date(2026, 10, 27),
                as_of=datetime(2026, 10, 27, 22, tzinfo=UTC),
                counts=UniverseCounts(nasdaq_listed=4, other_listed=0, options_symbols=0, cboe_symbols=0),
                optionable_carried=False,
                listings=(
                    listing("AAA", "Aaa Inc. - Common Stock"),
                    listing("BBB", "Bbb Inc. - Class A Common Stock"),
                    listing("BBBW", "Bbb Inc. - Warrant"),
                    listing("FUND", "Example ETF", etf=True),
                ),
            )
        )
        await session.commit()
    await engine.dispose()


def test_with_no_token_it_fails_at_once_and_writes_nothing(environment, tmp_path, capsys):
    out = tmp_path / "probe"

    assert cli.main(["run", "--out", str(out)]) == 1

    assert not out.exists()
    assert "no Schwab token" in capsys.readouterr().out


def test_a_new_run_draws_company_shares_from_the_stored_universe(environment, tmp_path, monkeypatch):
    asyncio.run(seed(environment))

    async def build(*args: object) -> Client:
        return Client()

    async def run(self: object) -> None:
        pass

    monkeypatch.setattr(cli, "build_schwab_client", build)
    monkeypatch.setattr(cli.VolumeProbeRunner, "run", run)
    monkeypatch.setattr(cli, "SystemClock", lambda: FixedClock(datetime(2026, 10, 28, 14, tzinfo=UTC)))
    out = tmp_path / "probe"

    assert cli.main(["run", "--out", str(out), "--pool", "5", "--seed", "7"]) == 0

    plan = VolumeProbeDir(out).load_plan()
    assert sorted(plan.pool) == ["AAA", "BBB"]
    assert (plan.listings, plan.company_shares, plan.seed) == (4, 2, 7)
    assert plan.session_day == date(2026, 10, 28)

    # Resumed the next day with no live comparison taken, it compares that day's session.
    monkeypatch.setattr(cli, "SystemClock", lambda: FixedClock(datetime(2026, 10, 29, 14, tzinfo=UTC)))
    assert cli.main(["run", "--out", str(out)]) == 0
    assert VolumeProbeDir(out).load_plan().session_day == date(2026, 10, 29)


def test_the_summary_command_needs_no_database(tmp_path, capsys):
    assert cli.main(["summary", str(tmp_path)]) == 0

    assert "nothing to summarise" in capsys.readouterr().out
