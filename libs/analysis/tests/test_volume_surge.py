"""The Volume surge rule on small synthetic numbers worked out by hand."""

import math
from datetime import UTC, date, datetime, timedelta

import pytest

from rs_analysis.price import normal_volume_before
from rs_analysis.volume_surge import (
    Floors,
    SubRule,
    VolumeNormal,
    typical_moves,
    unusual_volume,
    volume_normals,
    with_price_move,
)
from rs_domain import IntradayReading, ReadingOrigin, StoredDailyBar

DAY = date(2026, 12, 21)
FRIDAY = date(2026, 12, 18)
MARK = datetime(2026, 12, 21, 17, 45, tzinfo=UTC)
NORMAL = VolumeNormal(volume=100_000.0, spread=0.5, close=20.0, previous_close=20.0)


def reading(**overrides) -> IntradayReading:
    values = {
        "polled_at": MARK,
        "symbol": "ABCD",
        "price": 20.0,
        "previous_close": 20.0,
        "volume": 150_000,
        "quote_time": MARK,
        "origin": ReadingOrigin.LIVE,
    } | overrides
    return IntradayReading(**values)


def judge(found: IntradayReading, normal: VolumeNormal = NORMAL, **floors):
    # Half of a day's volume has usually traded by then, so the normal by then is 50,000.
    return unusual_volume(found, normal, share=0.5, floors=Floors(**floors))


def bars(closes: list[float], *, volumes: list[int] | None = None, adjusted: bool = True) -> list[StoredDailyBar]:
    """One bar per weekday, the last on Fri Dec 18."""
    every = (FRIDAY - timedelta(days=n) for n in range(len(closes) * 2))
    days = [day for day in every if day.weekday() < 5][: len(closes)][::-1]
    return [
        StoredDailyBar(
            symbol="ABCD",
            session_date=day,
            open=close,
            high=close,
            low=close,
            close=close,
            volume=1_000 if volumes is None else volumes[n],
            fetched_at=MARK - timedelta(days=1),
            adjusted=adjusted,
        )
        for n, (day, close) in enumerate(zip(days, closes, strict=True))
    ]


def test_unusual_volume_fires_at_three_times_the_normal_by_then():
    hit = judge(reading(volume=150_000))

    assert hit is not None
    assert hit.fired == (SubRule.UNUSUAL_VOLUME,)
    assert (hit.ticker, hit.polled_at) == ("ABCD", MARK)
    assert hit.inputs.normal_by_time == 50_000.0
    assert hit.inputs.volume_multiple == 3.0
    assert hit.inputs.normal_dollar_volume == 2_000_000.0
    assert hit.score == pytest.approx((math.log1p(150_000) - math.log1p(50_000)) / 0.5)
    assert judge(reading(volume=149_999)) is None


def test_the_score_is_of_the_volume_alone():
    still, moved = judge(reading()), judge(reading(price=40.0))

    assert still is not None and moved is not None
    assert still.score == moved.score


@pytest.mark.parametrize(
    "found",
    [
        reading(price=0.99),
        reading(quote_time=MARK - timedelta(minutes=31)),
        reading(suspected_split=True),
        # A 2-for-1, an 8-for-1 and a 1-for-25 since the bars were stored.
        reading(price=10.0, previous_close=10.0),
        reading(price=2.5, previous_close=2.5),
        reading(price=500.0, previous_close=500.0),
        # Nothing says which basis its volume is on.
        reading(previous_close=None),
    ],
)
def test_a_cheap_stock_an_old_quote_and_a_suspected_split_never_fire(found):
    assert judge(found) is None


def test_a_small_difference_from_the_stored_close_still_fires():
    assert judge(reading(previous_close=20.3)) is not None


def test_with_the_session_befores_bar_missing_the_latest_close_stands_in():
    unstored = VolumeNormal(volume=100_000.0, spread=0.5, close=20.0, previous_close=None)

    assert judge(reading(previous_close=23.0), unstored) is not None
    assert judge(reading(price=2.5, previous_close=2.5), unstored) is None


def test_the_floors_decide_which_stocks_are_judged():
    assert judge(reading(), min_dollar_volume=2_000_001.0) is None
    assert judge(reading(price=4.0), min_price=5.0) is None
    assert judge(reading(price=0.5), min_price=0.25) is not None


def compared(price: float, *, benchmark_price: float | None = 100.0, typical: float | None = 0.02):
    found = reading(price=price)
    hit = judge(found)
    assert hit is not None
    spy = None if benchmark_price is None else reading(symbol="SPY", price=benchmark_price, previous_close=100.0)
    return with_price_move(hit, found, spy, typical)


def test_price_move_fires_at_twice_the_typical_move_against_the_benchmark():
    # +6% with SPY +2% is 4% against it, twice the typical 2%.
    hit = compared(21.2001, benchmark_price=102.0)

    assert hit.fired == (SubRule.UNUSUAL_VOLUME, SubRule.PRICE_MOVE)
    assert hit.inputs.change == pytest.approx(0.06, abs=1e-4)
    assert hit.inputs.benchmark_change == pytest.approx(0.02)
    assert hit.inputs.move_multiple == pytest.approx(2.0, abs=1e-3)
    assert hit.inputs.price_missing is None
    assert compared(21.19, benchmark_price=102.0).fired == (SubRule.UNUSUAL_VOLUME,)
    assert compared(18.0).fired == (SubRule.UNUSUAL_VOLUME, SubRule.PRICE_MOVE)


@pytest.mark.parametrize(
    ("overrides", "why"),
    [
        ({"benchmark_price": None}, "no_benchmark_reading"),
        ({"typical": None}, "no_typical_move"),
    ],
)
def test_a_missing_comparison_is_said_and_unusual_volume_still_fires(overrides, why):
    hit = compared(30.0, **overrides)

    assert hit.fired == (SubRule.UNUSUAL_VOLUME,)
    assert hit.inputs.price_missing == why
    assert hit.inputs.move_multiple is None


def test_without_a_previous_close_the_price_is_not_compared():
    hit = judge(reading())
    assert hit is not None
    found = reading(previous_close=None)

    assert with_price_move(hit, found, None, 0.02).inputs.price_missing == "no_previous_close"


def test_a_benchmark_without_a_previous_close_is_said_as_the_benchmarks():
    found = reading()
    hit = judge(found)
    assert hit is not None
    spy = reading(symbol="SPY", previous_close=None)

    assert with_price_move(hit, found, spy, 0.02).inputs.price_missing == "no_benchmark_previous_close"


def test_a_sessions_normal_is_the_reports_over_the_sessions_before_it():
    stock = bars([20.0] * 70, volumes=list(range(1_000, 71_000, 1_000)))
    days = {DAY: FRIDAY, FRIDAY: date(2026, 12, 17)}

    normals = volume_normals(stock, stock, days)

    for day in days:
        assert normals[day].volume == normal_volume_before(stock, stock, day)
    assert (normals[DAY].volume, normals[FRIDAY].volume) == (40_500.0, 39_500.0)
    assert (normals[DAY].close, normals[DAY].previous_close) == (20.0, 20.0)


def test_the_spread_follows_how_much_the_daily_volume_varies():
    steady = volume_normals(bars([20.0] * 30), [], {DAY: FRIDAY})[DAY]
    varied = volume_normals(bars([20.0] * 30, volumes=[100, 10_000] * 15), [], {DAY: FRIDAY})[DAY]

    assert steady.spread == 0.25  # the floor
    assert varied.spread > 3


@pytest.mark.parametrize(
    "stock",
    [
        bars([20.0] * 19),
        bars([40.0] * 20 + [20.0] * 10, adjusted=False),
    ],
)
def test_too_little_history_and_a_suspected_split_give_no_normal(stock):
    assert volume_normals(stock, stock, {DAY: FRIDAY}) == {}


def test_the_typical_move_needs_enough_history():
    flat = bars([100.0] * 200)
    # Up 2%, flat, down 2%, flat: half the days move 2%.
    swinging = bars([20.0, 20.4, 20.4, 20.0] * 50)

    assert typical_moves(swinging, flat, [DAY])[DAY] == pytest.approx(1.4826 * 0.0196, abs=1e-4)
    assert typical_moves(swinging[-100:], flat[-100:], [DAY]) == {}
    assert typical_moves(flat, flat, [DAY]) == {}


def test_a_backfilled_reading_is_judged_by_its_scaled_volume_and_never_without_a_factor():
    scaled = judge(reading(origin=ReadingOrigin.BACKFILLED, volume=120_000, volume_scale=1.25))

    assert scaled is not None
    assert (scaled.inputs.volume, scaled.inputs.volume_multiple) == (150_000, 3.0)
    assert scaled.score == judge(reading(volume=150_000)).score
    assert judge(reading(origin=ReadingOrigin.BACKFILLED, volume=10**9)) is None
