"""Every value is synthetic."""

from datetime import UTC, date, datetime, timedelta

from rs_analysis.popularity import CHART_DAYS, chart_start
from rs_analysis.report import AVERAGE_SESSIONS, Measures, candle_graph, far_from_normal
from rs_domain import StoredDailyBar

LAST = date(2026, 12, 21)


def weekdays(count: int, end: date = LAST) -> list[date]:
    every = (end - timedelta(days=n) for n in range(count * 2))
    return [day for day in every if day.weekday() < 5][:count][::-1]


def bar(day: date, close: float, *, open: float | None = None, adjusted: bool = True) -> StoredDailyBar:
    opened = close if open is None else open
    return StoredDailyBar(
        symbol="ABCD", session_date=day, open=opened, high=max(opened, close), low=min(opened, close),
        close=close, volume=1, fetched_at=datetime(2026, 12, 21, tzinfo=UTC), adjusted=adjusted,
    )


def test_a_measure_at_twice_its_normal_or_more_is_far_from_it():
    found = far_from_normal({"volume": 2.0, "mentions": 1.999, "options volume": float("inf"), "the price move": None})

    assert found == Measures(far=("volume", "options volume"), unjudged=("the price move",))


def test_a_candle_is_up_when_it_closes_at_or_above_its_open():
    days = weekdays(3)
    bars = [bar(days[0], 11.0, open=10.0), bar(days[1], 9.0, open=10.0), bar(days[2], 10.0, open=10.0)]

    graph = candle_graph(LAST, {}, bars, bars)

    assert [candle.up for _, candle in graph.candles if candle] == [True, False, True]


def test_the_graph_covers_three_months_and_a_session_without_a_bar_is_a_gap():
    days = weekdays(100)
    missing = days[-3]
    bars = [bar(day, 10.0) for day in days]

    graph = candle_graph(LAST, {LAST: 7}, [b for b in bars if b.session_date != missing], bars)

    first = chart_start(LAST)
    assert [entry.day for entry in graph.days] == [first + timedelta(days=n) for n in range(CHART_DAYS)]
    assert graph.days[-1].mentions == 7 and graph.days[0].mentions is None
    assert [day for day, _ in graph.candles] == [day for day in days if day >= first]
    assert [day for day, candle in graph.candles if candle is None] == [missing]


def test_the_average_needs_every_one_of_its_sessions():
    days = weekdays(100)
    missing = days[-2]
    bars = [bar(day, float(n)) for n, day in enumerate(days)]

    graph = candle_graph(LAST, {}, [b for b in bars if b.session_date != missing], bars)
    average = dict(graph.average)

    # The graph's first session already has one, from the bars before the graph.
    first = graph.candles[0][0]
    index = days.index(first)
    assert average[first] == sum(range(index - AVERAGE_SESSIONS + 1, index + 1)) / AVERAGE_SESSIONS
    assert average[days[-3]] is not None
    assert average[missing] is None and average[days[-1]] is None


def test_a_suspected_split_is_marked():
    days = weekdays(40)
    bars = [bar(day, 100.0 if day < days[-5] else 50.0, adjusted=False) for day in days]

    assert candle_graph(LAST, {}, bars, bars).suspected_split
    assert not candle_graph(LAST, {}, bars[:-5], bars).suspected_split


def test_a_graph_reads_nothing_past_its_last_day():
    later = bar(LAST + timedelta(days=1), 99.0)

    graph = candle_graph(LAST, {}, [bar(LAST, 10.0), later], [bar(LAST, 10.0), later])

    assert [day for day, _ in graph.candles] == [LAST]
