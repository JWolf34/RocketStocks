"""Every value is synthetic."""

from datetime import UTC, date, datetime, timedelta

from rs_analysis.popularity import (
    CHART_DAYS,
    MentionDay,
    Normal,
    chart_data,
    chart_start,
    normal_popularity,
)
from rs_domain import StoredDailyBar

LAST = date(2026, 12, 21)


def boundaries(count: int) -> list[datetime]:
    return [datetime(2026, 12, 1, tzinfo=UTC) + timedelta(minutes=30 * n) for n in range(count)]


def bar(day: date, close: float) -> StoredDailyBar:
    return StoredDailyBar(
        symbol="ABCD", session_date=day, open=close, high=close, low=close, close=close, volume=1,
        fetched_at=datetime(2026, 12, 21, tzinfo=UTC), adjusted=True,
    )


def test_normal_is_the_median_reading_with_absence_as_zero_mentions_at_the_bottom_rank():
    polled = boundaries(48)
    bottoms = dict.fromkeys(polled, 500)

    often = normal_popularity(bottoms, dict.fromkeys(polled[:30], (85, 60)))
    rarely = normal_popularity(bottoms, dict.fromkeys(polled[:20], (85, 60)))

    assert often == Normal(mentions=60, rank=85)
    assert rarely == Normal(mentions=0, rank=500)


def test_too_few_polls_have_no_normal():
    assert normal_popularity(dict.fromkeys(boundaries(47), 500), {}) is None


def test_chart_days_tell_no_poll_from_no_mentions():
    first = chart_start(LAST)
    second = first + timedelta(days=1)

    data = chart_data(LAST, {first: 7, second: 0}, (), ())

    assert len(data.days) == CHART_DAYS
    assert (data.days[0], data.days[1], data.days[-1]) == (
        MentionDay(first, 7), MentionDay(second, 0), MentionDay(LAST, None)
    )


def test_chart_closes_cover_the_sessions_in_range():
    old = chart_start(LAST) - timedelta(days=1)
    monday, tuesday = date(2026, 12, 14), date(2026, 12, 15)

    data = chart_data(LAST, {}, [bar(old, 1.0), bar(monday, 10.0)], [bar(monday, 1.0), bar(tuesday, 1.0)])

    assert data.closes == ((monday, 10.0), (tuesday, None))
