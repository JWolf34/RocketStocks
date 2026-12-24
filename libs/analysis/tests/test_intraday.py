"""An intraday reading's maths on small synthetic numbers worked out by hand. The curve
here is made up for the arithmetic; it is not a measurement of any market."""

from datetime import UTC, date, datetime, timedelta

import pytest

from rs_analysis.intraday import (
    basis_gap,
    price_today,
    session_elapsed,
    share_traded,
    volume_today,
)
from rs_analysis.price import Gap, Missing
from rs_domain import IntradayReading, ReadingOrigin, StoredDailyBar

SYNTHETIC_CURVE = ((0.25, 0.4), (0.5, 0.6), (1.0, 0.9))
DAY = date(2026, 12, 21)
MARK = datetime(2026, 12, 21, 17, 45, tzinfo=UTC)


def reading(**overrides) -> IntradayReading:
    values = {
        "polled_at": MARK,
        "symbol": "ABCD",
        "price": 22.0,
        "previous_close": 20.0,
        "volume": 3_000,
        "quote_time": MARK,
        "origin": ReadingOrigin.LIVE,
    } | overrides
    return IntradayReading(**values)


def bars(count: int, *, close: float = 20.0, volume: int = 1_000, adjusted: bool = True) -> list[StoredDailyBar]:
    """`count` weekdays of bars ending on Fri Dec 18."""
    every = (date(2026, 12, 18) - timedelta(days=n) for n in range(count * 2))
    days = [day for day in every if day.weekday() < 5][:count][::-1]
    return [
        StoredDailyBar(
            symbol="ABCD",
            session_date=day,
            open=close,
            high=close,
            low=close,
            close=close,
            volume=volume,
            fetched_at=MARK - timedelta(days=1),
            adjusted=adjusted,
        )
        for day in days
    ]


def today(found: IntradayReading, stock: list[StoredDailyBar], *, elapsed: float = 0.5, curve=SYNTHETIC_CURVE):
    return volume_today(
        found, stock, bars(30), day=DAY, previous_session=date(2026, 12, 18), elapsed=elapsed, curve=curve
    )


@pytest.mark.parametrize(
    ("elapsed", "share"),
    [(0.0, 0.0), (0.125, 0.2), (0.25, 0.4), (0.375, 0.5), (0.75, 0.75), (1.0, 0.9)],
)
def test_the_share_runs_straight_between_the_curves_points_from_nothing_at_the_open(elapsed, share):
    assert share_traded(SYNTHETIC_CURVE, elapsed) == pytest.approx(share)


def test_the_share_of_the_session_elapsed_is_of_that_sessions_own_length():
    opens = datetime(2026, 12, 24, 14, 30, tzinfo=UTC)
    half_day, full_day = opens + timedelta(hours=3, minutes=30), opens + timedelta(hours=6, minutes=30)
    later = opens + timedelta(hours=1, minutes=45)

    assert session_elapsed(later, opens, half_day) == pytest.approx(0.5)
    assert session_elapsed(later, opens, full_day) == pytest.approx(1.75 / 6.5)
    assert session_elapsed(opens - timedelta(hours=1), opens, full_day) == 0.0
    assert session_elapsed(half_day + timedelta(hours=1), opens, half_day) == 1.0


def test_normal_volume_by_then_is_the_full_day_normal_times_the_curves_share():
    result = today(reading(), bars(30))
    assert (result.volume, result.normal) == (3_000, pytest.approx(600.0))


def test_a_bar_of_the_day_itself_never_counts_towards_its_normal():
    stock = bars(30)
    stock.append(stock[-1].model_copy(update={"session_date": DAY, "volume": 10**9}))
    assert today(reading(), stock).normal == pytest.approx(600.0)


@pytest.mark.parametrize(
    ("stock", "found", "curve", "why"),
    [
        (bars(19), reading(), SYNTHETIC_CURVE, Missing.SHORT_VOLUME_HISTORY),
        ([], reading(), SYNTHETIC_CURVE, Missing.SHORT_VOLUME_HISTORY),
        (bars(30), reading(), (), Missing.NO_VOLUME_CURVE),
        (bars(30), reading(suspected_split=True), SYNTHETIC_CURVE, Missing.SUSPECTED_SPLIT),
        # The previous close is half the stored one: a split since the bars were stored.
        (bars(30), reading(previous_close=10.0), SYNTHETIC_CURVE, Missing.SUSPECTED_SPLIT),
        (
            bars(20, close=40.0, adjusted=False) + bars(10, adjusted=False),
            reading(),
            SYNTHETIC_CURVE,
            Missing.SUSPECTED_SPLIT,
        ),
    ],
)
def test_each_reason_there_is_no_normal(stock, found, curve, why):
    assert today(found, stock, curve=curve).normal == Gap(why)


@pytest.mark.parametrize(
    "previous_close",
    [
        # 8-for-1 and 1-for-25, neither a ratio daily bars are searched for, and a small stock dividend.
        2.5,
        500.0,
        20.0 / 1.03,
    ],
)
def test_a_previous_close_on_another_basis_than_the_stored_one_is_a_split_at_any_ratio(previous_close):
    found = reading(previous_close=previous_close)
    assert today(found, bars(30)).normal == Gap(Missing.SUSPECTED_SPLIT)


@pytest.mark.parametrize("previous_close", [20.0, 20.01, 19.7, 20.3])
def test_a_small_difference_between_the_two_closes_is_not_a_split(previous_close):
    assert today(reading(previous_close=previous_close), bars(30)).normal == pytest.approx(600.0)


@pytest.mark.parametrize(
    ("previous_close", "latest_close", "why"),
    [
        (20.0, 20.0, None),
        # A real move since an older close.
        (23.0, 20.0, None),
        (17.0, 20.0, None),
        (25.0, 20.0, Missing.SUSPECTED_SPLIT),
        (2.5, 20.0, Missing.SUSPECTED_SPLIT),
        # No stored bars at all, so there is no normal to set the volume beside.
        (20.0, None, None),
        (None, 20.0, Missing.NO_PREVIOUS_CLOSE),
    ],
)
def test_without_the_session_befores_close_the_latest_stored_one_stands_in(previous_close, latest_close, why):
    assert basis_gap(reading(previous_close=previous_close), None, latest_close) == why


def test_the_report_uses_the_latest_stored_close_when_the_session_befores_bar_is_missing():
    stock = bars(31)[:-1]
    assert today(reading(), stock).normal == pytest.approx(600.0)
    assert today(reading(previous_close=2.5), stock).normal == Gap(Missing.SUSPECTED_SPLIT)


def test_a_reading_without_a_previous_close_has_no_normal():
    assert today(reading(previous_close=None), bars(30)).normal == Gap(Missing.NO_PREVIOUS_CLOSE)
    # With too little history there is no normal anyway, and that is the reason given.
    assert today(reading(previous_close=None), bars(19)).normal == Gap(Missing.SHORT_VOLUME_HISTORY)


def test_the_price_change_is_from_the_previous_close_beside_the_benchmarks():
    moved = price_today(reading(), reading(symbol="SPY", price=606.0, previous_close=600.0))
    assert moved.change == pytest.approx(0.1)
    assert moved.benchmark_change == pytest.approx(0.01)


def test_the_benchmark_has_nothing_to_compare_with():
    assert price_today(reading(), None, is_benchmark=True).benchmark_change is None


@pytest.mark.parametrize(
    ("found", "why"),
    [
        (reading(suspected_split=True), Missing.SUSPECTED_SPLIT),
        (reading(previous_close=None), Missing.NO_PREVIOUS_CLOSE),
    ],
)
def test_each_reason_there_is_no_price_change(found, why):
    assert price_today(found, None).change == Gap(why)


def test_a_missing_benchmark_reading_is_named():
    assert price_today(reading(), None).benchmark_change == Gap(Missing.NO_BENCHMARK_READING)
