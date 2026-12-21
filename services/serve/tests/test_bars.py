"""GET /v1/bars/{symbol}."""

from datetime import UTC, date, datetime, timedelta

import pytest

from rs_domain import StoredDailyBar
from rs_persistence import DailyBarRepository

FIRST, SECOND, THIRD = date(2026, 7, 6), date(2026, 7, 7), date(2026, 7, 8)
FETCHED = datetime(2026, 7, 8, 23, 0, tzinfo=UTC)


def _bar(symbol: str, session_date: date, **changes) -> StoredDailyBar:
    values = {"open": 10.0, "high": 12.0, "low": 9.0, "close": 11.0, "volume": 1000, "adjusted": True}
    return StoredDailyBar(
        symbol=symbol, session_date=session_date, fetched_at=FETCHED, **(values | changes)
    )


@pytest.fixture
async def seeded(session_factory):
    async with session_factory() as s:
        await DailyBarRepository(s).insert_many(
            [
                _bar("AAA", FIRST),
                # The middle bar was fetched last: as_of is the newest fetch, not the last row's.
                _bar("AAA", SECOND).model_copy(update={"fetched_at": FETCHED + timedelta(hours=1)}),
                _bar("AAA", THIRD, adjusted=False),
                _bar("BRK.B", THIRD),
            ]
        )
        await s.commit()


async def _get(client, auth_headers, symbol="AAA", **params):
    return await client.get(f"/v1/bars/{symbol}", params=params, headers=auth_headers)


def _sessions(response) -> list[str]:
    return [bar["session_date"] for bar in response.json()["data"]]


async def test_the_read(client, seeded, auth_headers):
    response = await _get(client, auth_headers, start="2026-07-06", end="2026-07-07")

    assert response.status_code == 200
    assert response.json() == {
        "data": [
            {
                "symbol": "AAA",
                "session_date": "2026-07-06",
                "open": 10.0,
                "high": 12.0,
                "low": 9.0,
                "close": 11.0,
                "volume": 1000,
                "fetched_at": "2026-07-08T23:00:00Z",
                "adjusted": True,
            },
            {
                "symbol": "AAA",
                "session_date": "2026-07-07",
                "open": 10.0,
                "high": 12.0,
                "low": 9.0,
                "close": 11.0,
                "volume": 1000,
                "fetched_at": "2026-07-09T00:00:00Z",
                "adjusted": True,
            },
        ],
        "meta": {"as_of": "2026-07-09T00:00:00Z", "start": "2026-07-06", "end": "2026-07-07"},
    }


async def test_an_omitted_end_is_the_latest_stored_session(client, seeded, auth_headers):
    response = await _get(client, auth_headers, start="2026-07-07")

    assert _sessions(response) == ["2026-07-07", "2026-07-08"]
    assert [bar["adjusted"] for bar in response.json()["data"]] == [True, False]
    assert response.json()["meta"]["end"] == "2026-07-08"


@pytest.mark.parametrize(
    ("params", "session"),
    [({}, "2026-07-08"), ({"end": "2026-07-07"}, "2026-07-07"), ({"end": "2026-12-01"}, "2026-07-08")],
)
async def test_an_omitted_start_is_the_latest_stored_session_up_to_the_end(
    client, seeded, auth_headers, params, session
):
    response = await _get(client, auth_headers, **params)

    assert _sessions(response) == [session]
    assert response.json()["meta"]["start"] == session
    assert response.json()["meta"]["end"] == params.get("end", session)


@pytest.mark.parametrize(("asked", "stored"), [("aaa", "AAA"), ("brk.b", "BRK.B"), ("BRK.B", "BRK.B")])
async def test_ticker_case_is_normalised(client, seeded, auth_headers, asked, stored):
    response = await _get(client, auth_headers, asked)

    assert response.json()["data"][0]["symbol"] == stored


@pytest.mark.parametrize(
    ("symbol", "params", "reason"),
    [
        ("ZZZ", {}, "no daily bars stored for ZZZ"),
        ("zzz", {"start": "2026-07-06"}, "no daily bars stored for ZZZ from 2026-07-06"),
        ("AAA", {"end": "2026-07-01"}, "no daily bars stored for AAA through 2026-07-01"),
        ("AAA", {"start": "2026-08-01"}, "no daily bars stored for AAA from 2026-08-01"),
        (
            "AAA",
            {"start": "2026-06-01", "end": "2026-06-30"},
            "no daily bars stored for AAA from 2026-06-01 through 2026-06-30",
        ),
    ],
)
async def test_no_bars_is_a_404_with_the_reason(client, seeded, auth_headers, symbol, params, reason):
    response = await _get(client, auth_headers, symbol, **params)

    assert response.status_code == 404
    assert response.json() == {"detail": reason}


@pytest.mark.parametrize(
    "params", [{"start": "2026-07-08", "end": "2026-07-06"}, {"start": "yesterday"}]
)
async def test_an_unusable_range_is_a_422(client, seeded, auth_headers, params):
    response = await _get(client, auth_headers, **params)

    assert response.status_code == 422
    assert response.json()["detail"][0]["loc"] == ["query", "start"]


async def test_an_unprintable_symbol_is_a_422(client, seeded, auth_headers):
    response = await _get(client, auth_headers, "A%00")

    assert response.status_code == 422


@pytest.mark.parametrize("headers", [{}, {"Authorization": "Bearer wrong-key-wrong-key"}])
async def test_a_missing_or_wrong_key_is_a_401(client, seeded, headers):
    response = await client.get("/v1/bars/AAA", headers=headers)

    assert response.status_code == 401
    assert response.json() == {"detail": "unauthorized"}
