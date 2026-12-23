"""The priced-in move and the totals of a Report's options section, over synthetic chains."""

from datetime import date

import pytest

from rs_analysis.options import (
    CallsAndPuts,
    NoOpenInterest,
    NoPricedIn,
    OpenInterestTotal,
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
    price: float | None = 40.0, volume: int = 0, non_standard: bool | None = False,
) -> OptionContract:
    return OptionContract(
        underlying="ABCD", option_symbol=f"ABCD  {expiry:%y%m%d}{side}{int(strike * 1000):08}{non_standard:d}",
        expiry=expiry, strike=strike, put_call=side, bid=bid, ask=ask, last=0.0, mark=0.0, bid_size=1,
        ask_size=1, last_size=0, volume=volume, quote_time=None, trade_time=None,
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


DAY_BEFORE = date(2026, 12, 17)


def held(contracts: list[OptionContract], *counts: int) -> list[OpenInterest]:
    return [
        OpenInterest(underlying="ABCD", option_symbol=c.option_symbol, open_interest=count)
        for c, count in zip(contracts, counts, strict=True)
    ]


def activity(chain, *, settled=NoOpenInterest.NOT_STORED, before=NoOpenInterest.NOT_STORED, earlier=()):
    return options_activity(
        SESSION, chain, settled=settled, previous_session=DAY_BEFORE, settled_before=before, earlier_totals=earlier
    )


CHAIN = [
    contract("C", 40.0, volume=5),
    contract("P", 40.0, volume=9),
    contract("C", 45.0, volume=7),
    contract("P", 45.0, volume=1),
    contract("C", 50.0),
]


def test_the_totals_and_the_normal():
    enough = activity(CHAIN, earlier=[10] * 19 + [1000])

    assert enough.traded == CallsAndPuts(12, 10)
    assert enough.normal == 10
    assert activity(CHAIN, earlier=[10] * 19).normal is None


def test_open_interest_is_the_session_befores_until_the_chains_own_has_settled():
    before = held(CHAIN, 1, 2, 4, 8, 16)

    waiting = activity(CHAIN, before=before)
    settled = activity(CHAIN, before=before, settled=held(CHAIN[:2], 100, 100))

    assert waiting.open_interest == waiting.open_interest_before == OpenInterestTotal(DAY_BEFORE, CallsAndPuts(21, 10))
    assert settled.open_interest == OpenInterestTotal(SESSION, CallsAndPuts(100, 100))
    assert settled.open_interest_before == waiting.open_interest_before
    # The most traded are compared with the session before's either way.
    for read in (waiting, settled):
        assert [(t.contract.volume, t.open_interest) for t in read.most_traded] == [(9, 2), (7, 4), (5, 1)]


def test_a_contract_the_morning_did_not_have_has_no_open_interest_and_a_real_zero_stays():
    read = activity(CHAIN, before=held(CHAIN[1:2], 0))

    assert read.open_interest.total == CallsAndPuts(0, 0)
    assert [t.open_interest for t in read.most_traded] == [0, None, None]


@pytest.mark.parametrize("why", list(NoOpenInterest))
def test_with_nothing_settled_before_the_reason_is_kept(why):
    waiting = activity(CHAIN, before=why)
    settled = activity(CHAIN, before=why, settled=held(CHAIN[:1], 3))

    assert waiting.open_interest == waiting.open_interest_before == OpenInterestTotal(DAY_BEFORE, why)
    assert settled.open_interest == OpenInterestTotal(SESSION, CallsAndPuts(3, 0))
    assert settled.open_interest_before.total is why
    assert {t.open_interest for t in settled.most_traded} == {None}


def test_a_morning_that_shares_no_contract_with_the_chain_is_not_a_total_of_zero():
    elsewhere = held([contract("C", 99.0)], 500)

    assert activity(CHAIN, before=elsewhere).open_interest.total is NoOpenInterest.NO_CONTRACTS
