"""The maths behind a Volume surge Alert's graphs: the usual full day, the three-month high and
the 15-minute steps of the last sessions."""

from datetime import UTC, date, datetime, timedelta

import pytest

from rs_analysis.intraday import VOLUME_CURVE
from rs_analysis.price import Gap, Missing
from rs_analysis.volume_graph import (
    graph_days,
    graph_session,
    sessions_graph,
    usual_volume,
    volume_three_month_high,
)
from rs_domain import IntradayReading, ReadingOrigin, StoredDailyBar, session_marks
from rs_sources.calendar import ExchangeCalendar

CALENDAR = ExchangeCalendar()
DAY = date(2026, 11, 30)  # a Monday; Friday the 27th closes early
HALF_DAY = date(2026, 11, 27)
SESSIONS = CALENDAR.sessions_in_range(DAY - timedelta(days=200), DAY - timedelta(days=1))


def _bars(volumes=None, *, closes=None, adjusted: bool = True) -> list[StoredDailyBar]:
    volumes = volumes or [1_000] * len(SESSIONS)
    closes = closes or [10.0] * len(SESSIONS)
    return [
        StoredDailyBar(
            symbol="ABCD", session_date=day, open=close, high=close, low=close, close=close, volume=volume,
            fetched_at=datetime(2026, 11, 28, tzinfo=UTC), adjusted=adjusted,
        )
        for day, volume, close in zip(SESSIONS, volumes, closes, strict=True)
    ]


def _reading(mark: datetime, volume: int, **overrides) -> IntradayReading:
    values = {
        "polled_at": mark, "symbol": "ABCD", "price": 10.0, "previous_close": 10.0, "volume": volume,
        "quote_time": mark, "origin": ReadingOrigin.LIVE,
    }
    return IntradayReading(**(values | overrides))


def test_the_usual_full_day_is_the_middle_80_percent_of_the_60_sessions_before():
    volumes = [1_000_000] * (len(SESSIONS) - 60) + list(range(1, 61))

    usual = usual_volume(_bars(volumes), _bars(), DAY)

    assert (usual.low, usual.high) == (pytest.approx(6.9), pytest.approx(54.1))


def test_the_usual_full_day_never_counts_the_day_itself_and_needs_20_sessions():
    short = _bars()[-19:]

    assert usual_volume(short, short, DAY) == Gap(Missing.SHORT_VOLUME_HISTORY)


def test_a_three_month_high_needs_three_months_and_no_split():
    bars = _bars([2_000] * 40 + [1_000] * (len(SESSIONS) - 40))  # the 2,000s are older than three months

    assert volume_three_month_high(1_000, bars, DAY)
    assert not volume_three_month_high(999, bars, DAY)
    assert not volume_three_month_high(5_000, bars[-30:], DAY)
    split = _bars(closes=[100.0] * (len(SESSIONS) - 5) + [10.0] * 5, adjusted=False)
    assert not volume_three_month_high(5_000, split, DAY)


def test_the_steps_are_the_differences_of_the_readings_and_a_missing_one_is_a_gap():
    marks = session_marks(CALENDAR, DAY)
    readings = [
        _reading(marks[0], 100),
        _reading(marks[1], 250),
        # marks[2] is missed: neither its step nor the next can be told.
        _reading(marks[3], 600),
        _reading(marks[4], 700, origin=ReadingOrigin.BACKFILLED, volume_scale=1.5),
        _reading(marks[5], 2_000, origin=ReadingOrigin.BACKFILLED, volume_scale=None),
        _reading(marks[6], 2_500),
        _reading(marks[7], 2_400),  # below the one before
        _reading(marks[8], 9_999),  # after the as-of time
    ]

    session = graph_session(DAY, readings, CALENDAR, marks[7], normal=1_000_000)

    assert [step.traded for step in session.steps[:9]] == [100, 150, None, None, 450, None, None, None, None]
    assert (session.due, len(session.steps), session.steps[8].price) == (8, 26, None)
    assert session.steps[0].typical == pytest.approx(1_000_000 * VOLUME_CURVE[0][1], rel=0.01)
    assert sum(step.typical for step in session.steps) == pytest.approx(1_000_000)


def test_a_half_day_is_as_long_as_it_was():
    session = graph_session(HALF_DAY, [], CALENDAR, datetime(2026, 11, 30, tzinfo=UTC), normal=100)

    assert len(session.steps) == 14
    assert session.steps[-1].share == 1.0


def _graph(readings, stock=None):
    stock = stock or _bars()
    return sessions_graph(
        graph_days(CALENDAR, DAY), readings, stock, _bars(), CALENDAR, session_marks(CALENDAR, DAY)[3]
    )


def test_the_graph_covers_the_last_five_sessions_from_the_first_with_a_reading():
    days = graph_days(CALENDAR, DAY)
    assert days == (date(2026, 11, 23), date(2026, 11, 24), date(2026, 11, 25), HALF_DAY, DAY)

    graph = _graph([_reading(session_marks(CALENDAR, day)[0], 100) for day in (days[2], DAY)])

    assert [session.day for session in graph.sessions] == [days[2], HALF_DAY, DAY]
    assert (graph.no_typical, graph.suspected_split) == (None, False)
    assert _graph([]) is None


@pytest.mark.parametrize(
    "readings_and_bars",
    [
        (lambda mark: _reading(mark, 100, previous_close=1.0), None),
        (lambda mark: _reading(mark, 100), _bars(closes=[100.0] * (len(SESSIONS) - 1) + [10.0], adjusted=False)),
    ],
)
def test_a_suspected_split_is_said(readings_and_bars):
    reading, bars = readings_and_bars

    # Two sessions back, so that the session before it is in the graph's window.
    assert _graph([reading(session_marks(CALENDAR, date(2026, 11, 25))[0])], bars).suspected_split
