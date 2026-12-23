"""GET /v1/chains/{underlying} and /v1/open-interest/{underlying}."""

from datetime import UTC, date, datetime

import pytest

from rs_domain import (
    ChainFetchRecord,
    ChainPass,
    FetchStatus,
    OpenInterest,
    OptionContract,
)
from rs_persistence import ChainRepository

FIRST, SECOND = date(2026, 7, 6), date(2026, 7, 7)
EVENING = datetime(2026, 7, 7, 22, 30, tzinfo=UTC)
MORNING = datetime(2026, 7, 8, 11, 30, tzinfo=UTC)
ROUTES = ["chains", "open-interest"]


def _record(chain_pass, underlying, session_date=SECOND, status=FetchStatus.OK, count=1, attempts=1):
    fetched = EVENING if chain_pass is ChainPass.EVENING else MORNING
    return ChainFetchRecord(
        session_date=session_date,
        chain_pass=chain_pass,
        underlying=underlying,
        status=status,
        attempts=attempts,
        contract_count=count,
        fetched_at=fetched - (SECOND - session_date),
    )


def _contract(underlying, strike=100.0, put_call="C", **changes) -> OptionContract:
    values = {
        "underlying": underlying,
        "option_symbol": f"{underlying}  260717{put_call}{int(strike * 1000):08d}",
        "expiry": date(2026, 7, 17),
        "strike": strike,
        "put_call": put_call,
        "bid": 1.0,
        "ask": 1.2,
        "last": 1.1,
        "mark": 1.1,
        "bid_size": 10,
        "ask_size": 12,
        "last_size": 1,
        "volume": 50,
        "quote_time": datetime(2026, 7, 7, 20, 0, tzinfo=UTC),
        "trade_time": None,
        "iv": 42.5,
        "delta": 0.5,
        "gamma": None,
        "theta": None,
        "vega": None,
        "rho": None,
        "underlying_price": 101.0,
        "multiplier": 100,
        "expiration_type": "S",
        "non_standard": False,
    }
    return OptionContract(**(values | changes))


@pytest.fixture
async def seeded(session_factory):
    async with session_factory() as s:
        repository = ChainRepository(s)
        for underlying, session_date, contracts in [
            ("AAA", FIRST, [_contract("AAA", 90.0)]),
            # Stored out of order: reads are by expiry, strike and side.
            ("AAA", SECOND, [_contract("AAA", 110.0), _contract("AAA", 100.0, "P")]),
            ("BRK.B", SECOND, [_contract("BRK.B")]),
        ]:
            count = len(contracts)
            await repository.store(_record(ChainPass.EVENING, underlying, session_date, count=count), contracts)
            await repository.store_open_interest(
                _record(ChainPass.MORNING, underlying, session_date, count=count),
                [
                    OpenInterest(underlying=underlying, option_symbol=c.option_symbol, open_interest=700)
                    for c in contracts
                ],
            )
        for chain_pass, store in [
            (ChainPass.EVENING, repository.store),
            (ChainPass.MORNING, repository.store_open_interest),
        ]:
            await store(_record(chain_pass, "TOMB", status=FetchStatus.FAILED, count=0, attempts=8))
            await store(_record(chain_pass, "REJ", status=FetchStatus.REJECTED, count=0))
            await store(_record(chain_pass, "NONE", status=FetchStatus.EMPTY, count=0))
        # Each pass has a record the other has not.
        await repository.store(_record(ChainPass.EVENING, "EVE", status=FetchStatus.EMPTY, count=0))
        await repository.store_open_interest(
            _record(ChainPass.MORNING, "MORN", FIRST, status=FetchStatus.EMPTY, count=0)
        )
        # The morning lags the evening: its latest session is the earlier one.
        await repository.store(_record(ChainPass.EVENING, "LAG", status=FetchStatus.EMPTY, count=0))
        await repository.store_open_interest(
            _record(ChainPass.MORNING, "LAG", FIRST, status=FetchStatus.EMPTY, count=0)
        )
        await s.commit()


async def _get(client, auth_headers, route, underlying="AAA", **params):
    return await client.get(f"/v1/{route}/{underlying}", params=params, headers=auth_headers)


async def test_the_chain_read(client, seeded, auth_headers):
    response = await _get(client, auth_headers, "chains", session_date="2026-07-07")

    assert response.status_code == 200
    body = response.json()
    assert body["meta"] == {"as_of": "2026-07-07T22:30:00Z", "session_date": "2026-07-07"}
    assert body["data"]["fetch"] == {
        "session_date": "2026-07-07",
        "chain_pass": "evening",
        "underlying": "AAA",
        "status": "ok",
        "attempts": 1,
        "contract_count": 2,
        "fetched_at": "2026-07-07T22:30:00Z",
    }
    put, call = body["data"]["contracts"]
    assert (put["strike"], put["put_call"], call["strike"], call["put_call"]) == (100.0, "P", 110.0, "C")
    assert put == _contract("AAA", 100.0, "P").model_dump(mode="json")
    assert "open_interest" not in put


async def test_the_chain_route_says_where_open_interest_is(client, auth_headers):
    paths = (await client.get("/openapi.json", headers=auth_headers)).json()["paths"]

    assert "`/v1/open-interest/{underlying}`" in paths["/v1/chains/{underlying}"]["get"]["description"]


async def test_the_open_interest_read(client, seeded, auth_headers):
    response = await _get(client, auth_headers, "open-interest", session_date="2026-07-07")

    assert response.status_code == 200
    assert response.json() == {
        "data": {
            "fetch": {
                "session_date": "2026-07-07",
                "chain_pass": "morning",
                "underlying": "AAA",
                "status": "ok",
                "attempts": 1,
                "contract_count": 2,
                "fetched_at": "2026-07-08T11:30:00Z",
            },
            "open_interest": [
                {"underlying": "AAA", "option_symbol": "AAA  260717C00110000", "open_interest": 700},
                {"underlying": "AAA", "option_symbol": "AAA  260717P00100000", "open_interest": 700},
            ],
        },
        "meta": {"as_of": "2026-07-08T11:30:00Z", "session_date": "2026-07-07"},
    }


def _rows(response) -> list:
    data = response.json()["data"]
    return data["contracts"] if "contracts" in data else data["open_interest"]


@pytest.mark.parametrize("route", ROUTES)
async def test_an_earlier_session_is_read_when_asked(client, seeded, auth_headers, route):
    response = await _get(client, auth_headers, route, session_date="2026-07-06")

    assert response.json()["meta"]["session_date"] == "2026-07-06"
    assert [row["option_symbol"] for row in _rows(response)] == ["AAA  260717C00090000"]


@pytest.mark.parametrize("route", ROUTES)
async def test_an_omitted_session_is_the_latest_swept(client, seeded, auth_headers, route):
    response = await _get(client, auth_headers, route)

    assert response.json()["meta"]["session_date"] == "2026-07-07"
    assert len(_rows(response)) == 2


async def test_the_latest_session_is_the_pass_s_own(client, seeded, auth_headers):
    response = await _get(client, auth_headers, "open-interest", "LAG")

    assert response.json()["meta"]["session_date"] == "2026-07-06"


@pytest.mark.parametrize("route", ROUTES)
@pytest.mark.parametrize(
    ("underlying", "status", "attempts"),
    [("TOMB", "failed", 8), ("REJ", "rejected", 1), ("NONE", "empty", 1)],
)
async def test_a_record_with_no_rows_says_why(
    client, seeded, auth_headers, route, underlying, status, attempts
):
    response = await _get(client, auth_headers, route, underlying)

    assert response.status_code == 200
    fetch = response.json()["data"]["fetch"]
    assert (fetch["status"], fetch["attempts"], fetch["contract_count"]) == (status, attempts, 0)
    assert _rows(response) == []


@pytest.mark.parametrize("asked", ["brk.b", "BRK.B"])
@pytest.mark.parametrize("route", ROUTES)
async def test_class_shares_are_spelled_as_the_universe_spells_them(
    client, seeded, auth_headers, route, asked
):
    response = await _get(client, auth_headers, route, asked)

    assert response.json()["data"]["fetch"]["underlying"] == "BRK.B"
    assert [row["underlying"] for row in _rows(response)] == ["BRK.B"]


@pytest.mark.parametrize(
    ("route", "underlying", "params", "reason"),
    [
        ("chains", "ZZZ", {}, "no evening chain fetch recorded for ZZZ"),
        ("chains", "MORN", {}, "no evening chain fetch recorded for MORN"),
        (
            "chains",
            "aaa",
            {"session_date": "2026-07-08"},
            "no evening chain fetch recorded for AAA for session 2026-07-08",
        ),
        ("open-interest", "ZZZ", {}, "no morning open-interest fetch recorded for ZZZ"),
        ("open-interest", "EVE", {}, "no morning open-interest fetch recorded for EVE"),
        (
            "open-interest",
            "AAA",
            {"session_date": "2026-07-08"},
            "no morning open-interest fetch recorded for AAA for session 2026-07-08",
        ),
    ],
)
async def test_never_swept_is_a_404_with_the_reason(
    client, seeded, auth_headers, route, underlying, params, reason
):
    response = await _get(client, auth_headers, route, underlying, **params)

    assert response.status_code == 404
    assert response.json() == {"detail": reason}


@pytest.mark.parametrize("route", ROUTES)
async def test_an_unusable_session_is_a_422(client, seeded, auth_headers, route):
    response = await _get(client, auth_headers, route, session_date="yesterday")

    assert response.status_code == 422
    assert response.json()["detail"][0]["loc"] == ["query", "session_date"]


@pytest.mark.parametrize("route", ROUTES)
@pytest.mark.parametrize("headers", [{}, {"Authorization": "Bearer wrong-key-wrong-key"}])
async def test_a_missing_or_wrong_key_is_a_401(client, seeded, route, headers):
    response = await client.get(f"/v1/{route}/AAA", headers=headers)

    assert response.status_code == 401
    assert response.json() == {"detail": "unauthorized"}
