"""GET /v1/earnings/{ticker}."""

from datetime import UTC, date, datetime, timedelta

import pytest

from rs_domain import EarningsOrigin, EarningsTime, StoredEarnings
from rs_persistence import EarningsSnapshotRepository

OLDER, LATEST, BACKFILLED = date(2026, 7, 7), date(2026, 7, 8), date(2026, 7, 9)
PAST_REPORT, NEXT_REPORT = date(2026, 7, 2), date(2026, 8, 6)
FETCHED = datetime(2026, 7, 9, 0, 30, tzinfo=UTC)


def _row(ticker: str, snapshot_date: date, report_date: date, **changes) -> StoredEarnings:
    values = {
        "origin": EarningsOrigin.NIGHTLY,
        "time_of_day": None,
        "fiscal_quarter": None,
        "eps_forecast": None,
        "estimate_count": None,
        "eps_actual": None,
        "surprise_pct": None,
        "fetched_at": FETCHED,
    }
    return StoredEarnings(
        ticker=ticker, snapshot_date=snapshot_date, report_date=report_date, **(values | changes)
    )


@pytest.fixture
async def seeded(session_factory):
    async with session_factory() as s:
        await EarningsSnapshotRepository(s).insert_many(
            [
                _row("AAA", OLDER, NEXT_REPORT, eps_forecast=1.0, fetched_at=FETCHED - timedelta(days=1)),
                # A later day of the same snapshot was fetched later: as_of is the newest fetch.
                _row("AAA", LATEST, NEXT_REPORT, fetched_at=FETCHED),
                _row(
                    "AAA",
                    LATEST,
                    PAST_REPORT,
                    time_of_day=EarningsTime.AFTER_HOURS,
                    fiscal_quarter="2026-06",
                    eps_forecast=1.25,
                    estimate_count=7,
                    eps_actual=1.5,
                    surprise_pct=20.0,
                    fetched_at=FETCHED - timedelta(minutes=1),
                ),
                _row("BRK.B", LATEST, NEXT_REPORT),
                _row("GONE", OLDER, NEXT_REPORT),
                # A backfill stored after the latest nightly snapshot, and one on a nightly date.
                _row("AAA", BACKFILLED, PAST_REPORT, origin=EarningsOrigin.BACKFILL),
                _row("AAA", OLDER, PAST_REPORT, origin=EarningsOrigin.BACKFILL),
                _row("AAA", LATEST, PAST_REPORT, origin=EarningsOrigin.BACKFILL),
            ]
        )
        await s.commit()


async def _get(client, auth_headers, ticker="AAA", **params):
    return await client.get(f"/v1/earnings/{ticker}", params=params, headers=auth_headers)


async def test_the_read_and_the_default_is_the_latest_nightly_snapshot(client, seeded, auth_headers):
    response = await _get(client, auth_headers)

    assert response.status_code == 200
    assert response.json() == {
        "data": [
            {
                "snapshot_date": "2026-07-08",
                "origin": "nightly",
                "ticker": "AAA",
                "report_date": "2026-07-02",
                "time_of_day": "after_hours",
                "fiscal_quarter": "2026-06",
                "eps_forecast": 1.25,
                "estimate_count": 7,
                "eps_actual": 1.5,
                "surprise_pct": 20.0,
                "fetched_at": "2026-07-09T00:29:00Z",
            },
            {
                "snapshot_date": "2026-07-08",
                "origin": "nightly",
                "ticker": "AAA",
                "report_date": "2026-08-06",
                "time_of_day": None,
                "fiscal_quarter": None,
                "eps_forecast": None,
                "estimate_count": None,
                "eps_actual": None,
                "surprise_pct": None,
                "fetched_at": "2026-07-09T00:30:00Z",
            },
        ],
        "meta": {"as_of": "2026-07-09T00:30:00Z", "snapshot_date": "2026-07-08"},
    }


async def test_a_named_date_that_is_the_latest_also_reads_its_backfill_rows(client, seeded, auth_headers):
    response = await _get(client, auth_headers, snapshot_date="2026-07-08")

    assert [row["origin"] for row in response.json()["data"]] == ["nightly", "backfill", "nightly"]


async def test_a_named_date_reads_that_snapshot_with_each_origin(client, seeded, auth_headers):
    response = await _get(client, auth_headers, snapshot_date="2026-07-07")

    body = response.json()
    assert [(row["report_date"], row["origin"]) for row in body["data"]] == [
        ("2026-07-02", "backfill"),
        ("2026-08-06", "nightly"),
    ]
    assert body["meta"] == {"as_of": "2026-07-09T00:30:00Z", "snapshot_date": "2026-07-07"}


async def test_ticker_case_is_normalised(client, seeded, auth_headers):
    response = await _get(client, auth_headers, "brk.b")

    assert response.json()["data"][0]["ticker"] == "BRK.B"


@pytest.mark.parametrize(
    ("ticker", "params"),
    [
        ("ZZZ", {}),
        # Listed only in an older snapshot: the default does not reach back for it.
        ("GONE", {}),
        ("AAA", {"snapshot_date": "2026-07-01"}),
    ],
)
async def test_nothing_stored_is_a_404(client, seeded, auth_headers, ticker, params):
    response = await _get(client, auth_headers, ticker, **params)

    assert response.status_code == 404
    assert response.json() == {"detail": "no earnings snapshot"}


async def test_no_snapshot_at_all_is_a_404(client, session_factory, auth_headers):
    response = await _get(client, auth_headers)

    assert response.status_code == 404
    assert response.json() == {"detail": "no earnings snapshot"}


@pytest.mark.parametrize("headers", [{}, {"Authorization": "Bearer wrong-key-wrong-key"}])
async def test_a_missing_or_wrong_key_is_a_401(client, seeded, headers):
    response = await client.get("/v1/earnings/AAA", headers=headers)

    assert response.status_code == 401
    assert response.json() == {"detail": "unauthorized"}
