"""Every value is synthetic."""

from datetime import UTC, date, datetime, timedelta

import pytest

from rs_analysis.popularity import (
    CHART_DAYS,
    MIN_USUAL_DAYS,
    USUAL_DAYS,
    MentionDay,
    Normal,
    UsualRange,
    chart_data,
    chart_start,
    mentions_graph,
    normal_popularity,
    usual_range,
)
from rs_domain import StoredDailyBar

LAST = date(2026, 12, 21)


def boundaries(count: int) -> list[datetime]:
    return [datetime(2026, 12, 1, tzinfo=UTC) + timedelta(minutes=30 * n) for n in range(count)]


def bar(day: date, close: float, *, adjusted: bool = True) -> StoredDailyBar:
    return StoredDailyBar(
        symbol="ABCD", session_date=day, open=close, high=close, low=close, close=close, volume=1,
        fetched_at=datetime(2026, 12, 21, tzinfo=UTC), adjusted=adjusted,
    )


def days_before(count: int, mentions: int) -> dict[date, int]:
    return {LAST - timedelta(days=back): mentions for back in range(1, count + 1)}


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


def test_the_usual_range_is_the_middle_80_percent_of_the_days_before():
    # 0 to 100, one day each, out of order.
    highs = {LAST - timedelta(days=1 + (n * 37) % 90): n for n in range(90)}

    assert usual_range(highs, LAST) == UsualRange(pytest.approx(8.9), pytest.approx(80.1))


def test_the_usual_range_takes_only_the_90_days_before_the_day_shown():
    inside = days_before(USUAL_DAYS, 40)
    outside = {LAST: 9_999, LAST - timedelta(days=USUAL_DAYS + 1): 9_999, LAST + timedelta(days=1): 9_999}

    assert usual_range(inside | outside, LAST) == UsualRange(40.0, 40.0)


def test_too_few_polled_days_have_no_usual_range():
    assert usual_range(days_before(MIN_USUAL_DAYS - 1, 40), LAST) is None
    assert usual_range(days_before(MIN_USUAL_DAYS, 40), LAST) == UsualRange(40.0, 40.0)


@pytest.mark.parametrize(("adjusted", "suspected"), [(False, True), (True, False)])
def test_a_graph_suspects_a_split_across_a_session_with_no_bar(adjusted, suspected):
    before, after = date(2026, 12, 14), date(2026, 12, 16)
    stock = [bar(after, 1.0, adjusted=adjusted), bar(before, 10.0, adjusted=adjusted)]
    benchmark = [bar(date(2026, 12, 15), 1.0)]

    graph = mentions_graph(LAST, {}, stock, benchmark)

    assert graph.suspected_split is suspected
    assert graph.data.closes == ((before, 10.0), (date(2026, 12, 15), None), (after, 1.0))


def test_a_split_before_the_graphs_range_does_not_matter():
    first = chart_start(LAST)
    stock = [bar(first - timedelta(days=1), 10.0, adjusted=False), bar(first, 1.0, adjusted=False)]

    assert not mentions_graph(LAST, {}, stock, ()).suspected_split
