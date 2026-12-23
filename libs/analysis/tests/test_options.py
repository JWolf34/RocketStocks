"""The priced-in move and the totals of a Report's options section, over synthetic chains."""

from datetime import date

import pytest

from rs_analysis.options import (
    CallsAndPuts,
    NoPricedIn,
    PricedIn,
    options_activity,
    priced_in_move,
)
from rs_domain import OpenInterest, OptionContract

SESSION = date(2026, 12, 18)
WEEK_OUT = date(2026, 12, 25)  # exactly 7 days after the session
LATER = date(2027, 1, 15)


def contract(
    side: str, strike: float = 40.0, expiry: date = WEEK_OUT, *, bid: float = 1.0, ask: float = 1.2,
    price: float | None = 40.0, volume: int = 0, open_interest: int = 0, non_standard: bool | None = False,
) -> OptionContract:
    return OptionContract(
        underlying="ABCD", option_symbol=f"ABCD  {expiry:%y%m%d}{side}{int(strike * 1000):08}{non_standard:d}",
        expiry=expiry, strike=strike, put_call=side, bid=bid, ask=ask, last=0.0, mark=0.0, bid_size=1,
        ask_size=1, last_size=0, volume=volume, open_interest=open_interest, quote_time=None, trade_time=None,
        iv=None, delta=None, gamma=None, theta=None, vega=None, rho=None, underlying_price=price,
        multiplier=100, expiration_type="S", non_standard=non_standard,
    )


def straddle(strike: float = 40.0, expiry: date = WEEK_OUT, **quote) -> list[OptionContract]:
    return [contract("C", strike, expiry, **quote), contract("P", strike, expiry, **quote)]


def test_the_move_is_the_at_the_money_call_plus_put_over_the_price():
    chain = [*straddle(35.0, bid=6.0, ask=6.2), *straddle(40.0), *straddle(45.0, bid=7.0, ask=7.2)]

    priced = priced_in_move(chain, SESSION)

    assert priced.expiry == WEEK_OUT
    assert priced.move == pytest.approx(2.2 / 40.0)


def test_it_is_on_the_first_expiry_at_least_seven_days_out():
    chain = [*straddle(expiry=date(2026, 12, 24), bid=5.0, ask=5.0), *straddle(expiry=LATER, bid=2.0, ask=2.0),
             *straddle(expiry=date(2027, 2, 19), bid=9.0, ask=9.0)]

    assert priced_in_move(chain, SESSION) == PricedIn(pytest.approx(4.0 / 40.0), LATER)


def test_the_strike_is_the_nearest_to_the_price_and_the_lower_of_two_as_near():
    chain = [*straddle(35.0, price=37.5, bid=3.0, ask=3.0), *straddle(40.0, price=37.5)]

    assert priced_in_move(chain, SESSION).move == pytest.approx(6.0 / 37.5)


def test_adjusted_contracts_are_left_out():
    chain = [*straddle(40.0, expiry=WEEK_OUT, non_standard=True, bid=9.0, ask=9.0), *straddle(expiry=LATER)]

    assert priced_in_move(chain, SESSION) == PricedIn(pytest.approx(2.2 / 40.0), LATER)


@pytest.mark.parametrize(
    "chain",
    [
        [contract("C", bid=0.0), contract("P")],
        [contract("C", bid=1.3, ask=1.2), contract("P")],
        [contract("C"), contract("P", 45.0)],
    ],
    ids=["no bid", "crossed", "no put at the strike"],
)
def test_a_missing_quote_is_said(chain):
    assert priced_in_move(chain, SESSION) == PricedIn(NoPricedIn.NO_QUOTE, WEEK_OUT)


def test_quotes_wider_than_half_their_middle_are_too_wide():
    # Spreads together of 1.0 against middles together of 2.0, then of 1.02.
    at_the_limit = priced_in_move(straddle(bid=0.75, ask=1.25), SESSION)
    past_it = priced_in_move(straddle(bid=0.745, ask=1.255), SESSION)

    assert at_the_limit.move == pytest.approx(2.0 / 40.0)
    assert past_it == PricedIn(NoPricedIn.WIDE_QUOTE, WEEK_OUT)


def test_no_expiry_far_enough_and_no_stock_price_are_said():
    assert priced_in_move(straddle(expiry=date(2026, 12, 24)), SESSION) == PricedIn(NoPricedIn.NO_EXPIRY, None)
    assert priced_in_move(straddle(price=None), SESSION) == PricedIn(NoPricedIn.NO_STOCK_PRICE, WEEK_OUT)


def test_the_totals_the_normal_and_the_most_traded():
    chain = [
        contract("C", 40.0, volume=5, open_interest=1),
        contract("P", 40.0, volume=9, open_interest=2),
        contract("C", 45.0, volume=7, open_interest=4),
        contract("P", 45.0, volume=1, open_interest=8),
        contract("C", 50.0, volume=0, open_interest=16),
    ]
    settled = [OpenInterest(underlying="ABCD", option_symbol=c.option_symbol, open_interest=100) for c in chain[:2]]
    earlier = [10] * 19 + [1000]

    own = options_activity(SESSION, chain, settled=None, previous_session=date(2026, 12, 17), earlier_totals=earlier)
    later = options_activity(
        SESSION, chain, settled=settled, previous_session=date(2026, 12, 17), earlier_totals=earlier[:19]
    )

    assert own.traded == CallsAndPuts(12, 10)
    assert own.normal == 10
    assert (own.open_interest, own.open_interest_session) == (CallsAndPuts(21, 10), date(2026, 12, 17))
    assert [c.volume for c in own.most_traded] == [9, 7, 5]
    assert (later.open_interest, later.open_interest_session) == (CallsAndPuts(100, 100), SESSION)
    assert later.normal is None
