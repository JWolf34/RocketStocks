"""The maths behind a Popularity Alert's conclusion: the three-month high, and the price
move held against the stock's typical daily move."""

from datetime import UTC, date, datetime, timedelta

import pytest

from rs_analysis.alert_note import (
    PriceResponse,
    move_size,
    price_response,
    session_change,
    three_month_high,
    typical_move_before,
)
from rs_analysis.popularity import chart_start
from rs_analysis.price import Gap, Missing
from rs_domain import StoredDailyBar

DAY = date(2026, 7, 6)
BEGINS = datetime(2026, 1, 5, 15, 0, tzinfo=UTC)
TYPICAL = 0.03


def _respond(change: float | None, before: float | None = None, typical: float = TYPICAL) -> PriceResponse:
    return price_response(change, move_size(change, typical), move_size(before, typical))


@pytest.mark.parametrize(
    ("change", "response"),
    [
        (0.0, PriceResponse.BARELY_MOVED),
        (0.03, PriceResponse.BARELY_MOVED),  # exactly 1x
        (-0.03, PriceResponse.BARELY_MOVED),
        (0.0301, PriceResponse.MOVED),
        (0.0599, PriceResponse.MOVED),
        (0.06, PriceResponse.NOTABLE),  # exactly 2x
        (-0.06, PriceResponse.NOTABLE),
    ],
)
def test_a_move_is_judged_in_typical_moves(change, response):
    assert _respond(change) is response


@pytest.mark.parametrize("change", [0.0, 0.05, None])
def test_a_notable_move_in_the_session_before_came_first(change):
    assert _respond(change, before=-0.06) is PriceResponse.MOVED_FIRST
    assert _respond(change, before=0.059) is not PriceResponse.MOVED_FIRST


def test_a_notable_move_now_is_said_of_now():
    assert _respond(0.09, before=0.09) is PriceResponse.NOTABLE


def test_a_missing_price_or_typical_move_is_not_judged():
    assert _respond(None) is PriceResponse.MISSING
    assert price_response(0.5, None, None) is PriceResponse.UNJUDGED
    assert move_size(0.5, Gap(Missing.SHORT_MOVE_HISTORY)) is None
    assert move_size(Gap(Missing.NO_BAR, DAY), TYPICAL) is None


def test_a_three_month_high_is_at_least_every_reading_of_the_three_months():
    highs = {DAY - timedelta(days=30): 120, DAY: 150}

    assert three_month_high(150, highs, BEGINS, DAY)
    assert not three_month_high(150, highs | {DAY - timedelta(days=60): 151}, BEGINS, DAY)


def test_a_history_shorter_than_three_months_has_no_three_month_high():
    late = datetime.combine(chart_start(DAY) + timedelta(days=1), datetime.min.time(), tzinfo=UTC)

    assert not three_month_high(150, {DAY: 150}, late + timedelta(hours=12), DAY)
    assert not three_month_high(150, {DAY: 150}, None, DAY)


def _bars(symbol: str, closes: list[float]) -> list[StoredDailyBar]:
    """One bar a day, the last of them the day before DAY."""
    first = DAY - timedelta(days=len(closes))
    return [
        StoredDailyBar(
            symbol=symbol,
            session_date=first + timedelta(days=n),
            open=close,
            high=close,
            low=close,
            close=close,
            volume=1,
            fetched_at=BEGINS,
            adjusted=True,
        )
        for n, close in enumerate(closes)
    ]


def _swinging(count: int) -> list[float]:
    return [(10.0, 10.1, 10.1)[n % 3] for n in range(count)]


def test_the_typical_move_is_measured_on_the_sessions_before_the_day_alone():
    stock, spy = _bars("GME", _swinging(200)), _bars("SPY", [500.0] * 200)
    typical = typical_move_before(stock, spy, DAY)
    jumped = stock[-1].model_copy(update={"session_date": DAY, "close": 14.0})

    assert typical == pytest.approx(1.4826 * 0.01, rel=0.02)
    assert typical_move_before([*stock, jumped], spy, DAY) == typical


@pytest.mark.parametrize(
    ("closes", "why"),
    [
        ([], Missing.SHORT_MOVE_HISTORY),
        (_swinging(50), Missing.SHORT_MOVE_HISTORY),
        ([10.0] * 200, Missing.NO_DEVIATION),
    ],
)
def test_a_typical_move_that_cannot_be_measured_says_why(closes, why):
    assert typical_move_before(_bars("GME", closes), _bars("SPY", [500.0] * len(closes)), DAY) == Gap(why)


def test_a_sessions_change_is_close_to_close_and_names_a_missing_bar():
    stock = _bars("GME", [10.0, 11.0])
    previous, session = stock[0].session_date, stock[1].session_date

    assert session_change(stock, session, previous) == pytest.approx(0.1)
    assert session_change(stock[1:], session, previous) == Gap(Missing.NO_BAR, previous)
