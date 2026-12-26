"""The maths behind the graphs inside a post's rows: the last days' polls and readings, and the
change over three months beside the benchmark's."""

from datetime import UTC, date, datetime, timedelta

import pytest

from rs_analysis.row_graphs import change_graph, recent_graph, recent_start
from rs_domain import IntradayReading, ReadingOrigin, StoredDailyBar, session_marks
from rs_sources.calendar import ExchangeCalendar

CALENDAR = ExchangeCalendar()
DAY = date(2026, 11, 30)  # a Monday
AS_OF = session_marks(CALENDAR, DAY)[3]  # 10:30 in New York
POLL = timedelta(minutes=30)
SESSIONS = CALENDAR.sessions_in_range(DAY - timedelta(days=150), DAY - timedelta(days=1))


def _reading(mark: datetime, price: float = 10.0, previous_close: float = 10.0) -> IntradayReading:
    return IntradayReading(
        polled_at=mark, symbol="ABCD", price=price, previous_close=previous_close, volume=1, quote_time=mark,
        origin=ReadingOrigin.LIVE,
    )


def _bar(day: date, close: float, *, adjusted: bool = True) -> StoredDailyBar:
    return StoredDailyBar(
        symbol="ABCD", session_date=day, open=close, high=close, low=close, close=close, volume=1,
        fetched_at=datetime(2026, 11, 29, tzinfo=UTC), adjusted=adjusted,
    )


def test_a_poll_without_the_stock_is_zero_and_a_missed_one_is_none():
    start = recent_start(AS_OF)
    polls = {start + n * POLL: 500 for n in (0, 1, 3)} | {AS_OF + POLL: 500}

    graph = recent_graph(AS_OF, polls, {start + POLL: (4, 25), AS_OF + POLL: (1, 9_999)}, [], [], CALENDAR)

    assert [count for _, count in graph.mentions[:4]] == [0, 25, None, 0]
    # The boundary at the as-of time has no poll yet, which may still be running.
    assert graph.mentions[-1] == (AS_OF - POLL, None)
    assert graph.days == tuple(DAY - timedelta(days=back) for back in (4, 3, 2, 1, 0))


def test_the_sessions_hold_the_readings_up_to_the_as_of_time():
    later = session_marks(CALENDAR, DAY)[4]
    marks = session_marks(CALENDAR, DAY)
    readings = [_reading(marks[0]), _reading(marks[2]), _reading(later, 99.0)]

    graph = recent_graph(AS_OF, {}, {}, readings, [], CALENDAR)

    # Thursday the 26th was Thanksgiving.
    assert [session.day for session in graph.sessions] == [date(2026, 11, 27), DAY]
    today = graph.sessions[-1]
    assert [step.price for step in today.steps[: today.due]] == [10.0, None, 10.0, None]
    assert not graph.no_readings and not graph.suspected_split
    assert recent_graph(AS_OF, {}, {}, [], [], CALENDAR).no_readings


def test_readings_a_tenfold_apart_from_the_bars_are_a_suspected_split():
    bars = [_bar(day, 10.0) for day in SESSIONS]
    reading = _reading(session_marks(CALENDAR, DAY)[0], 100.0, previous_close=100.0)

    assert recent_graph(AS_OF, {}, {}, [reading], bars, CALENDAR).suspected_split


def test_both_changes_start_from_the_first_session_both_closed():
    days = SESSIONS[-4:]
    stock = [_bar(days[0], 8.0), _bar(days[1], 10.0), _bar(days[3], 11.0)]
    spy = [_bar(day, close) for day, close in zip(days[1:], (100.0, 101.0, 102.0), strict=True)]

    graph = change_graph(DAY, stock, spy, is_benchmark=False)

    assert graph.since == days[1]
    assert [value for _, value in graph.stock] == [None, 0.0, None, pytest.approx(0.1)]
    assert graph.benchmark is not None
    assert [value for _, value in graph.benchmark] == [None, 0.0, pytest.approx(0.01), pytest.approx(0.02)]
    assert not graph.suspected_split


def test_the_change_covers_three_months_and_the_benchmark_has_no_comparison():
    bars = [_bar(day, 20.0 if day < DAY - timedelta(days=91) else 10.0) for day in SESSIONS]

    graph = change_graph(DAY, bars, bars, is_benchmark=True)

    assert graph.benchmark is None
    assert graph.first == DAY - timedelta(days=91)
    assert {value for _, value in graph.stock} == {0.0}


def test_a_split_in_the_three_months_is_seen_and_no_bars_start_nowhere():
    bars = [_bar(day, close, adjusted=False) for day, close in zip(SESSIONS[-2:], (100.0, 10.0), strict=True)]

    assert change_graph(DAY, bars, [], is_benchmark=False).suspected_split
    empty = change_graph(DAY, [], [], is_benchmark=False)
    assert empty.since is None and empty.stock == ()
