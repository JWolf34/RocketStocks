"""A Report's price and volume maths on small synthetic histories worked out by hand."""

from datetime import UTC, date, datetime, timedelta

import pytest

from rs_analysis.price import Gap, Missing, Move, price_reading, volume_reading
from rs_domain import StoredDailyBar

FETCHED = datetime(2027, 1, 1, tzinfo=UTC)
# The typical daily move of returns that alternate +-1% against a flat benchmark.
TYPICAL = 1.4826 * 0.01


def days(count: int) -> list[date]:
    every = (date(2025, 1, 6) + timedelta(days=n) for n in range(count * 2))
    return [d for d in every if d.weekday() < 5][:count]


def bars(
    closes: list[float], *, on: list[date] | None = None, volumes: list[int] | None = None, adjusted: bool = True
) -> list[StoredDailyBar]:
    on = on or days(len(closes))
    return [
        StoredDailyBar(
            symbol="ABCD",
            session_date=day,
            open=close,
            high=close,
            low=close,
            close=close,
            volume=1000 if volumes is None else volumes[i],
            fetched_at=FETCHED,
            adjusted=adjusted,
        )
        for i, (day, close) in enumerate(zip(on, closes, strict=True))
    ]


def closes_of(returns: list[float], start: float = 100.0) -> list[float]:
    closes = [start]
    for r in returns:
        closes.append(closes[-1] * (1 + r))
    return closes


def alternating(count: int) -> list[float]:
    return [0.01 if n % 2 else -0.01 for n in range(count)]


def flat(count: int) -> list[StoredDailyBar]:
    return bars([100.0] * count)


def test_moves_are_close_to_close_and_against_the_benchmark_over_the_same_sessions():
    stock = closes_of([*alternating(260), 0.03])
    benchmark = [100.0] * 261 + [102.0]

    reading = price_reading(bars(stock), bars(benchmark))

    one = reading.moves[0]
    assert one.change == pytest.approx(0.03)
    assert one.excess == pytest.approx(0.01)
    assert one.multiple == pytest.approx(0.01 / TYPICAL)
    five = reading.moves[1]
    assert five.change == pytest.approx(stock[-1] / stock[-6] - 1)
    assert five.excess == pytest.approx(stock[-1] / stock[-6] - 1 - 0.02)
    assert five.multiple == pytest.approx(abs(five.excess) / (TYPICAL * 5**0.5))
    assert [m.horizon for m in reading.moves] == [1, 5, 20]
    assert reading.close == pytest.approx(stock[-1])
    assert (reading.session, reading.sessions_behind) == (days(262)[-1], 0)


@pytest.mark.parametrize(("before", "measured"), [(120, True), (119, False)])
def test_the_typical_move_needs_120_sessions_before_the_move_began(before, measured):
    # `before` daily moves precede the 20-session move, which therefore does not count itself.
    stock = closes_of(alternating(before + 20))

    twenty = price_reading(bars(stock), flat(len(stock))).moves[2]

    assert isinstance(twenty.excess, float)
    if measured:
        assert isinstance(twenty.multiple, float)
    else:
        assert twenty.multiple == Gap(Missing.SHORT_MOVE_HISTORY)


def test_a_stock_that_never_moved_against_the_benchmark_has_no_typical_move():
    reading = price_reading(flat(200), flat(200))
    assert reading.moves[0].multiple == Gap(Missing.NO_DEVIATION)


def test_a_move_longer_than_the_history_says_too_few_sessions():
    on = days(30)
    reading = price_reading(bars([10.0, 11.0], on=on[-2:]), bars([100.0] * 30, on=on))

    one, five, twenty = reading.moves
    assert one.change == pytest.approx(0.1)
    gap = Gap(Missing.TOO_FEW_SESSIONS)
    assert five == Move(5, gap, gap, gap)
    assert twenty == Move(20, gap, gap, gap)


def test_a_missing_bar_is_named_and_does_not_shift_the_horizon():
    on = days(30)
    stock = bars([10.0] * 29, on=[*on[:-6], *on[-5:]])

    reading = price_reading(stock, flat(30))

    assert reading.moves[1].change == Gap(Missing.NO_BAR, on[-6])
    assert reading.moves[0].change == 0.0


def test_a_missing_benchmark_bar_leaves_the_move_and_says_why_the_rest_is_missing():
    on = days(30)
    benchmark = bars([100.0] * 29, on=[*on[:-6], *on[-5:]])

    five = price_reading(flat(30), benchmark).moves[1]

    gap = Gap(Missing.NO_BENCHMARK_BAR, on[-6])
    assert five == Move(5, 0.0, gap, gap)


def test_a_stock_behind_the_benchmark_is_measured_to_its_own_last_bar():
    reading = price_reading(flat(27), flat(30))
    assert (reading.session, reading.sessions_behind) == (days(27)[-1], 3)
    assert reading.moves[0].excess == 0.0


def test_an_unadjusted_split_in_the_move_takes_the_whole_row():
    closes = [100.0] * 29 + [50.0]

    reading = price_reading(bars(closes, adjusted=False), flat(30))
    adjusted = price_reading(bars(closes), flat(30))

    gap = Gap(Missing.SUSPECTED_SPLIT)
    assert reading.moves[0] == Move(1, gap, gap, gap)
    assert adjusted.moves[0].change == pytest.approx(-0.5)


def test_an_unadjusted_split_in_the_history_only_takes_the_typical_move():
    closes = closes_of(alternating(200))
    closes[:50] = [c * 2 for c in closes[:50]]

    one = price_reading(bars(closes, adjusted=False), flat(201)).moves[0]

    assert isinstance(one.change, float) and isinstance(one.excess, float)
    assert one.multiple == Gap(Missing.SUSPECTED_SPLIT)


def test_the_benchmark_has_moves_and_nothing_to_compare_them_with():
    reading = price_reading(flat(30), flat(30), is_benchmark=True)
    assert reading.is_benchmark
    assert [(m.excess, m.multiple) for m in reading.moves] == [(None, None)] * 3


def test_no_bars_give_no_reading():
    assert price_reading([], flat(30)) is None
    assert volume_reading([], flat(30)) is None


def test_normal_volume_is_the_median_of_the_60_sessions_before():
    # 10 old sessions that must not count, 31 of 100, 29 of 300, then the one shown.
    volumes = [9_999] * 10 + [100] * 31 + [300] * 29 + [500]

    reading = volume_reading(bars([10.0] * 71, volumes=volumes), flat(71))

    assert (reading.volume, reading.normal) == (500, 100.0)


@pytest.mark.parametrize(("earlier", "normal"), [(20, 1000.0), (19, Gap(Missing.SHORT_VOLUME_HISTORY))])
def test_normal_volume_needs_20_earlier_sessions(earlier, normal):
    reading = volume_reading(bars([10.0] * (earlier + 1)), flat(earlier + 1))
    assert reading.normal == normal


def test_an_unadjusted_split_leaves_no_normal_volume():
    closes = [100.0] * 40 + [50.0] * 10
    reading = volume_reading(bars(closes, adjusted=False), flat(50))
    assert reading.normal == Gap(Missing.SUSPECTED_SPLIT)
