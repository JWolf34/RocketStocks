"""GET /v1/intraday-readings/{symbol}."""

from datetime import UTC, datetime, timedelta

import pytest

from rs_domain import IntradayPoll, IntradayReading, ReadingOrigin
from rs_persistence import IntradayRepository

PATH = "/v1/intraday-readings/"
STEP = timedelta(minutes=15)
# A full session has 26 marks, 9:45 to 16:00 Eastern; the day after Thanksgiving has 14, to 13:00.
MONDAY = [datetime(2026, 7, 6, 13, 45, tzinfo=UTC) + n * STEP for n in range(26)]
TUESDAY = [mark + timedelta(days=1) for mark in MONDAY]
HALF_DAY = [datetime(2026, 11, 27, 14, 45, tzinfo=UTC) + n * STEP for n in range(14)]
QUOTE_AGE = timedelta(seconds=2)
POLL_TOOK = timedelta(seconds=40)


def _reading(symbol: str, mark: datetime, origin=ReadingOrigin.LIVE, **changes) -> IntradayReading:
    values = {"price": 20.14, "previous_close": 20.06, "volume": 2_100_000, "quote_time": mark - QUOTE_AGE}
    return IntradayReading(polled_at=mark, symbol=symbol, origin=origin, **(values | changes))


def _poll(mark: datetime, failed: int = 0) -> IntradayPoll:
    return IntradayPoll(polled_at=mark, asked=100, read=100 - failed, failed=failed, completed_at=mark + POLL_TOOK)


@pytest.fixture
def store(session_factory):
    async def store(readings=(), polls=()):
        async with session_factory() as s:
            repository = IntradayRepository(s)
            await repository.insert_readings(readings)
            for poll in polls:
                await repository.record_poll(poll)
            await s.commit()

    return store


def _marks(rows: list[dict]) -> list[datetime]:
    return [datetime.fromisoformat(row["polled_at"]) for row in rows]


async def test_readings_carry_their_values_origin_and_as_of(client, auth_headers, store):
    # Monday's first mark backfilled, the rest live, the last with no previous close.
    backfilled = _reading(
        "AAA", MONDAY[0], ReadingOrigin.BACKFILLED, volume=1_000, previous_close=None, volume_scale=1.25
    )
    live = [_reading("AAA", mark) for mark in MONDAY[1:]]
    await store([backfilled, *live, _reading("BBB", MONDAY[1])], [_poll(mark) for mark in MONDAY[1:]])

    response = await client.get(PATH + " aaa ", params={"start": "2026-07-06"}, headers=auth_headers)

    assert response.status_code == 200
    body = response.json()
    assert body["data"]["gaps"] == []
    readings = body["data"]["readings"]
    assert _marks(readings) == MONDAY
    expected = {
        "polled_at": "2026-07-06T13:45:00Z",
        "symbol": "AAA",
        "price": 20.14,
        "previous_close": None,
        "volume": 1_000,
        "volume_scale": 1.25,
        "quote_time": "2026-07-06T13:44:58Z",
        "origin": "backfilled",
    }
    assert {name: readings[0][name] for name in expected} == expected
    assert (readings[1]["origin"], readings[1]["volume_scale"]) == ("live", None)
    assert body["meta"] == {"as_of": "2026-07-06T19:59:58Z", "start": "2026-07-06", "end": "2026-07-06"}


async def test_a_mark_without_a_reading_is_a_gap_with_its_reason(client, auth_headers, store):
    unread, unpolled = MONDAY[1], MONDAY[2]
    await store(
        [_reading("AAA", mark) for mark in MONDAY if mark not in (unread, unpolled)],
        [_poll(mark, failed=7 if mark == unread else 0) for mark in MONDAY if mark != unpolled],
    )

    body = (await client.get(PATH + "AAA", headers=auth_headers)).json()

    assert body["data"]["gaps"] == [
        {
            "polled_at": "2026-07-06T14:00:00Z",
            "reason": "not_read",
            "poll": {
                "polled_at": "2026-07-06T14:00:00Z",
                "asked": 100,
                "read": 93,
                "failed": 7,
                "completed_at": "2026-07-06T14:00:40Z",
            },
        },
        {"polled_at": "2026-07-06T14:15:00Z", "reason": "no_poll", "poll": None},
    ]
    assert len(body["data"]["readings"]) == 24


async def test_the_default_is_the_session_of_the_latest_reading(client, auth_headers, store):
    await store([_reading("AAA", MONDAY[-1]), _reading("AAA", TUESDAY[0])])

    body = (await client.get(PATH + "AAA", headers=auth_headers)).json()

    assert _marks(body["data"]["readings"]) == [TUESDAY[0]]
    assert _marks(body["data"]["gaps"]) == TUESDAY[1:]
    assert (body["meta"]["start"], body["meta"]["end"]) == ("2026-07-07", "2026-07-07")


async def test_an_omitted_start_reaches_back_to_the_latest_reading_up_to_end(client, auth_headers, store):
    await store([_reading("AAA", MONDAY[-1])], [_poll(mark) for mark in TUESDAY])

    body = (await client.get(PATH + "AAA", params={"end": "2026-07-07"}, headers=auth_headers)).json()

    assert (body["meta"]["start"], body["meta"]["end"]) == ("2026-07-06", "2026-07-07")
    assert [gap["reason"] for gap in body["data"]["gaps"]] == ["not_read"] * 26


async def test_a_session_the_stock_was_never_read_in_is_all_gaps(client, auth_headers, store):
    await store([_reading("AAA", MONDAY[-1])], [_poll(mark, failed=100) for mark in TUESDAY])

    body = (
        await client.get(PATH + "AAA", params={"start": "2026-07-07", "end": "2026-07-07"}, headers=auth_headers)
    ).json()

    assert body["data"]["readings"] == []
    assert _marks(body["data"]["gaps"]) == TUESDAY
    assert body["meta"]["as_of"] == "2026-07-07T20:00:40Z"


async def test_a_start_after_the_latest_reading_runs_to_the_latest_poll(client, auth_headers, store):
    await store([_reading("AAA", MONDAY[-1])], [_poll(mark) for mark in TUESDAY])

    body = (await client.get(PATH + "AAA", params={"start": "2026-07-07"}, headers=auth_headers)).json()

    assert (body["meta"]["start"], body["meta"]["end"]) == ("2026-07-07", "2026-07-07")
    assert _marks(body["data"]["gaps"]) == TUESDAY


async def test_days_without_a_session_and_the_afternoon_of_a_half_day_are_not_gaps(client, auth_headers, store):
    await store([_reading("AAA", mark) for mark in HALF_DAY])

    # Thanksgiving, the half day after it and the weekend.
    params = {"start": "2026-11-26", "end": "2026-11-29"}
    body = (await client.get(PATH + "AAA", params=params, headers=auth_headers)).json()

    assert _marks(body["data"]["readings"]) == HALF_DAY
    assert body["data"]["gaps"] == []


async def test_no_gap_is_listed_before_anything_was_stored(client, auth_headers, store):
    # Another stock's backfill is the first thing stored.
    await store([_reading("BBB", MONDAY[2], ReadingOrigin.BACKFILLED), _reading("AAA", MONDAY[4])])

    params = {"start": "1900-01-01", "end": "9999-12-31"}
    body = (await client.get(PATH + "AAA", params=params, headers=auth_headers)).json()

    gaps = _marks(body["data"]["gaps"])
    assert gaps[:3] == [MONDAY[2], MONDAY[3], MONDAY[5]]
    assert (body["meta"]["start"], body["meta"]["end"]) == ("1900-01-01", "9999-12-31")


async def test_a_mark_still_awaiting_its_poll_is_not_yet_a_gap(client, auth_headers, store, clock):
    await store([_reading("AAA", MONDAY[0])], [_poll(MONDAY[0])])
    params = {"start": "2026-07-06", "end": "2026-07-06"}

    # 14:00 has no record 14 minutes on, and is missed a minute later.
    clock.instant = MONDAY[1] + timedelta(minutes=14)
    running = (await client.get(PATH + "AAA", params=params, headers=auth_headers)).json()
    clock.instant = MONDAY[1] + STEP
    missed = (await client.get(PATH + "AAA", params=params, headers=auth_headers)).json()

    assert running["data"]["gaps"] == []
    assert _marks(missed["data"]["gaps"]) == [MONDAY[1]]


@pytest.mark.parametrize(
    ("symbol", "params", "asked"),
    [
        ("ZZZ", {}, ""),
        ("ZZZ", {"start": "2026-07-06", "end": "2026-07-06"}, " from 2026-07-06 through 2026-07-06"),
        ("AAA", {"start": "2026-07-11", "end": "2026-07-12"}, " from 2026-07-11 through 2026-07-12"),
        ("AAA", {"end": "2026-07-02"}, " through 2026-07-02"),
        ("AAA", {"start": "2026-07-07"}, " from 2026-07-07"),
    ],
)
async def test_nothing_to_serve_is_a_404_with_its_reason(client, auth_headers, store, symbol, params, asked):
    await store([_reading("AAA", MONDAY[0])])

    response = await client.get(PATH + symbol, params=params, headers=auth_headers)

    assert response.status_code == 404
    assert response.json() == {"detail": f"no intraday readings stored for {symbol}{asked}"}


async def test_a_reversed_range_is_a_422(client, auth_headers):
    params = {"start": "2026-07-07", "end": "2026-07-06"}

    response = await client.get(PATH + "AAA", params=params, headers=auth_headers)

    assert response.status_code == 422
    assert response.json()["detail"][0]["msg"] == "start must not be after end"


async def test_the_route_needs_the_key(client):
    for headers in ({}, {"Authorization": "Bearer wrong-key-wrong-key"}):
        assert (await client.get(PATH + "AAA", headers=headers)).status_code == 401
