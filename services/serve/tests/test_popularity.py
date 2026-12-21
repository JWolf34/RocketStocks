"""GET /v1/popularity/{ticker}."""

from datetime import UTC, datetime, timedelta

import pytest

from rs_domain import PopularityOrigin, PopularitySnapshot
from rs_persistence import PopularityRepository

FIRST = datetime(2026, 7, 6, 14, 0, tzinfo=UTC)
SECOND, THIRD = FIRST + timedelta(minutes=30), FIRST + timedelta(minutes=60)
FETCH_DELAY = timedelta(seconds=5)


def _snapshot(ticker: str, polled_at: datetime, **changes) -> PopularitySnapshot:
    values = {
        "rank": 3,
        "mentions": 120,
        "upvotes": 450,
        "rank_24h_ago": 7,
        "mentions_24h_ago": 40,
        "origin": PopularityOrigin.LIVE,
        "fetched_at": polled_at + FETCH_DELAY,
    }
    return PopularitySnapshot(ticker=ticker, polled_at=polled_at, **(values | changes))


@pytest.fixture
async def seeded(session_factory):
    async with session_factory() as s:
        await PopularityRepository(s).insert_many(
            [
                _snapshot("AAA", FIRST, upvotes=None, rank_24h_ago=None, mentions_24h_ago=None,
                          origin=PopularityOrigin.V1_IMPORT),
                # The middle poll was fetched last: as_of is the newest fetch, not the last row's.
                _snapshot("AAA", SECOND, fetched_at=THIRD + timedelta(hours=1)),
                _snapshot("AAA", THIRD),
                _snapshot("BRK.B", THIRD),
            ]
        )
        await s.commit()


async def _get(client, auth_headers, ticker="AAA", **params):
    return await client.get(f"/v1/popularity/{ticker}", params=params, headers=auth_headers)


def _polls(response) -> list[str]:
    return [snapshot["polled_at"] for snapshot in response.json()["data"]]


async def test_the_read(client, seeded, auth_headers):
    response = await _get(client, auth_headers, start="2026-07-06T14:00:00Z", end="2026-07-06T14:30:00Z")

    assert response.status_code == 200
    assert response.json() == {
        "data": [
            {
                "polled_at": "2026-07-06T14:00:00Z",
                "ticker": "AAA",
                "rank": 3,
                "mentions": 120,
                "upvotes": None,
                "rank_24h_ago": None,
                "mentions_24h_ago": None,
                "fetched_at": "2026-07-06T14:00:05Z",
                "origin": "v1_import",
            },
            {
                "polled_at": "2026-07-06T14:30:00Z",
                "ticker": "AAA",
                "rank": 3,
                "mentions": 120,
                "upvotes": 450,
                "rank_24h_ago": 7,
                "mentions_24h_ago": 40,
                "fetched_at": "2026-07-06T16:00:00Z",
                "origin": "live",
            },
        ],
        "meta": {
            "as_of": "2026-07-06T16:00:00Z",
            "start": "2026-07-06T14:00:00Z",
            "end": "2026-07-06T14:30:00Z",
        },
    }


async def test_an_omitted_end_is_the_latest_stored_poll(client, seeded, auth_headers):
    response = await _get(client, auth_headers, start="2026-07-06T14:30:00Z")

    assert _polls(response) == ["2026-07-06T14:30:00Z", "2026-07-06T15:00:00Z"]
    assert response.json()["meta"]["end"] == "2026-07-06T15:00:00Z"


@pytest.mark.parametrize(
    ("params", "polled_at", "end"),
    [
        ({}, "2026-07-06T15:00:00Z", "2026-07-06T15:00:00Z"),
        ({"end": "2026-07-06T14:45:00Z"}, "2026-07-06T14:30:00Z", "2026-07-06T14:45:00Z"),
    ],
)
async def test_an_omitted_start_is_the_latest_stored_poll_up_to_the_end(
    client, seeded, auth_headers, params, polled_at, end
):
    response = await _get(client, auth_headers, **params)

    assert _polls(response) == [polled_at]
    assert response.json()["meta"]["start"] == polled_at
    assert response.json()["meta"]["end"] == end


async def test_ticker_case_is_normalised(client, seeded, auth_headers):
    response = await _get(client, auth_headers, "brk.b")

    assert response.json()["data"][0]["ticker"] == "BRK.B"


@pytest.mark.parametrize(
    ("ticker", "params", "reason"),
    [
        ("zzz", {}, "no Popularity snapshots stored for ZZZ"),
        (
            "AAA",
            {"end": "2026-07-01T00:00:00Z"},
            "no Popularity snapshots stored for AAA through 2026-07-01T00:00:00+00:00",
        ),
        (
            "AAA",
            {"start": "2026-08-01T00:00:00Z"},
            "no Popularity snapshots stored for AAA from 2026-08-01T00:00:00+00:00",
        ),
    ],
)
async def test_no_snapshots_is_a_404_with_the_reason(client, seeded, auth_headers, ticker, params, reason):
    response = await _get(client, auth_headers, ticker, **params)

    assert response.status_code == 404
    assert response.json() == {"detail": reason}


@pytest.mark.parametrize(
    "params",
    [
        {"start": "2026-07-06T15:00:00Z", "end": "2026-07-06T14:00:00Z"},
        {"start": "2026-07-06T14:00:00"},
        {"start": "2026-07-06T10:00:00-04:00"},
    ],
)
async def test_an_unusable_range_is_a_422(client, seeded, auth_headers, params):
    response = await _get(client, auth_headers, **params)

    assert response.status_code == 422
    assert response.json()["detail"][0]["loc"] == ["query", "start"]


@pytest.mark.parametrize("headers", [{}, {"Authorization": "Bearer wrong-key-wrong-key"}])
async def test_a_missing_or_wrong_key_is_a_401(client, seeded, headers):
    response = await client.get("/v1/popularity/AAA", headers=headers)

    assert response.status_code == 401
    assert response.json() == {"detail": "unauthorized"}
