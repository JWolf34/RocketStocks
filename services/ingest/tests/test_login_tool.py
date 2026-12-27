"""The operator's Schwab sign-in on a machine with no browser: what it asks schwab-py for and
what it stores. Schwab's answer is faked; nothing here reaches it."""

import asyncio
import json
import sys
from pathlib import Path

import pytest

from rs_ingest.tools import login
from rs_persistence import SchwabTokenStore, build_engine, build_session_factory

TOKEN = {"creation_timestamp": 1_800_000_000, "token": {"access_token": "a", "refresh_token": "r"}}


@pytest.fixture
def environment(migrated_db_url, monkeypatch, tmp_path):
    monkeypatch.chdir(tmp_path)  # no .env
    monkeypatch.setenv("RS_DB_URL", migrated_db_url)
    monkeypatch.setenv("SCHWAB_API_KEY", "key")
    monkeypatch.setenv("SCHWAB_API_SECRET", "secret")
    monkeypatch.setenv("RS_EDGAR_USER_AGENT", "RocketStocks ci@example.com")
    monkeypatch.delenv("SCHWAB_CALLBACK_URL", raising=False)
    monkeypatch.setattr(sys, "argv", ["login", "--manual"])


def _schwab_answers(monkeypatch, written: dict) -> list[tuple]:
    calls = []

    def manual_flow(api_key, app_secret, callback_url, token_path):
        calls.append((api_key, app_secret, callback_url))
        Path(token_path).write_text(json.dumps(written))

    monkeypatch.setattr("schwab.auth.client_from_manual_flow", manual_flow)
    return calls


async def _stored(db_url: str) -> dict | None:
    engine = build_engine(db_url)  # its own: the command runs its own event loop
    try:
        return await SchwabTokenStore(build_session_factory(engine)).load()
    finally:
        await engine.dispose()


def test_the_manual_flow_stores_the_token_it_is_answered_with(environment, session_factory, migrated_db_url, monkeypatch, capsys):
    calls = _schwab_answers(monkeypatch, TOKEN)

    assert login.main() == 0

    assert calls == [("key", "secret", "https://127.0.0.1:8182")]
    assert asyncio.run(_stored(migrated_db_url)) == TOKEN
    assert "token from manual login flow stored" in capsys.readouterr().out


def test_an_answer_that_is_no_token_is_not_stored(environment, session_factory, migrated_db_url, monkeypatch):
    _schwab_answers(monkeypatch, {"access_token": "bare"})

    assert login.main() == 1

    assert asyncio.run(_stored(migrated_db_url)) is None
