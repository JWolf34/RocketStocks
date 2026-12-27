"""GET /v1/universe."""

from datetime import UTC, date, datetime, timedelta

import pytest

from rs_domain import UniverseCounts, UniverseListing, UniverseSnapshot
from rs_persistence import UniverseRepository

EARLIER, LATEST = date(2026, 7, 6), date(2026, 7, 7)
AS_OF = datetime(2026, 7, 6, 22, 0, tzinfo=UTC)


def _listing(symbol: str, optionable: bool) -> UniverseListing:
    return UniverseListing(
        symbol=symbol,
        security_name=f"{symbol} Common Stock",
        exchange="Q",
        etf=False,
        financial_status=None,
        cqs_symbol=None,
        nasdaq_symbol=symbol,
        optionable=optionable,
    )


def _snapshot(day: date, as_of: datetime, carried: bool, *listings: UniverseListing) -> UniverseSnapshot:
    counts = UniverseCounts(
        nasdaq_listed=len(listings), other_listed=0, options_symbols=1, cboe_symbols=None
    )
    return UniverseSnapshot(
        snapshot_date=day, as_of=as_of, counts=counts, optionable_carried=carried, listings=listings
    )


@pytest.fixture
async def seeded(session_factory):
    async with session_factory() as s:
        repository = UniverseRepository(s)
        await repository.save(_snapshot(EARLIER, AS_OF, False, _listing("AAA", True)))
        await repository.save(
            _snapshot(LATEST, AS_OF + timedelta(days=1), True, _listing("BBB", False), _listing("AAA", True))
        )
        await s.commit()


async def _get(client, auth_headers, **params):
    return await client.get("/v1/universe", params=params, headers=auth_headers)


async def test_the_read(client, seeded, auth_headers):
    response = await _get(client, auth_headers, snapshot_date="2026-07-06")

    assert response.status_code == 200
    assert response.json() == {
        "data": [
            {
                "symbol": "AAA",
                "security_name": "AAA Common Stock",
                "exchange": "Q",
                "etf": False,
                "financial_status": None,
                "cqs_symbol": None,
                "nasdaq_symbol": "AAA",
                "optionable": True,
            }
        ],
        "meta": {
            "as_of": "2026-07-06T22:00:00Z",
            "snapshot_date": "2026-07-06",
            "optionable_carried": False,
        },
    }


async def test_an_omitted_date_is_the_latest_snapshot(client, seeded, auth_headers):
    response = await _get(client, auth_headers)

    listings = response.json()["data"]
    assert [(entry["symbol"], entry["optionable"]) for entry in listings] == [("AAA", True), ("BBB", False)]
    assert response.json()["meta"] == {
        "as_of": "2026-07-07T22:00:00Z",
        "snapshot_date": "2026-07-07",
        "optionable_carried": True,
    }


async def test_a_date_with_no_snapshot_is_a_404_with_the_reason(client, seeded, auth_headers):
    response = await _get(client, auth_headers, snapshot_date="2026-07-05")

    assert response.status_code == 404
    assert response.json() == {"detail": "no Universe snapshot stored for 2026-07-05"}


async def test_an_empty_store_is_a_404_with_the_reason(client, auth_headers):
    response = await _get(client, auth_headers)

    assert response.status_code == 404
    assert response.json() == {"detail": "no Universe snapshot stored"}


@pytest.mark.parametrize("headers", [{}, {"Authorization": "Bearer wrong-key-wrong-key"}])
async def test_a_missing_or_wrong_key_is_a_401(client, seeded, headers):
    response = await client.get("/v1/universe", headers=headers)

    assert response.status_code == 401
    assert response.json() == {"detail": "unauthorized"}
