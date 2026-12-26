"""The priced-in move and the totals of a Report's options section, over synthetic chains."""

from datetime import date

import pytest

from rs_analysis.options import (
    CallsAndPuts,
    NoOpenInterest,
    NoPricedIn,
    PricedIn,
    StrikesGraph,
    StrikeVolume,
    options_activity,
    priced_in_move,
    strikes_graph,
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
        underlying="ABCD", option_symbol=f"ABCD{non_standard:d} {expiry:%y%m%d}{side}{int(strike * 1000):08}",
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


def interest(contracts: list[OptionContract], *counts: int) -> list[OpenInterest]:
    return [
        OpenInterest(underlying="ABCD", option_symbol=c.option_symbol, open_interest=count)
        for c, count in zip(contracts, counts, strict=True)
    ]


PREVIOUS = date(2026, 12, 17)


def test_the_totals_the_normal_and_the_most_traded():
    chain = [
        contract("C", 40.0, volume=5),
        contract("P", 40.0, volume=9),
        contract("C", 45.0, volume=7),
        contract("P", 45.0, volume=1),
        contract("C", 50.0, volume=0),
    ]
    # One row is of a contract that expired the session before, which the chain no longer lists.
    expired = contract("P", 30.0, PREVIOUS)
    before = interest([*chain[:4], expired], 1, 2, 4, 8, 16)
    settled = interest(chain[:2], 100, 100)
    earlier = [10] * 19 + [1000]

    own = options_activity(
        SESSION, chain, settled=None, before=before, previous_session=PREVIOUS, earlier_totals=earlier
    )
    later = options_activity(
        SESSION, chain, settled=settled, before=before, previous_session=PREVIOUS, earlier_totals=earlier[:19]
    )

    assert own.traded == CallsAndPuts(12, 10)
    assert own.normal == 10
    assert (own.open_interest, own.open_interest_session) == (CallsAndPuts(5, 26), PREVIOUS)
    assert [c.volume for c in own.most_traded] == [9, 7, 5]
    assert (later.open_interest, later.open_interest_session) == (CallsAndPuts(100, 100), SESSION)
    assert later.normal is None
    for activity in (own, later):  # each contract is compared with the session before's
        assert activity.before_session == PREVIOUS
        assert [activity.before.get(c.option_symbol) for c in activity.most_traded] == [2, 4, 1]


@pytest.mark.parametrize("why", list(NoOpenInterest))
def test_with_nothing_settled_the_open_interest_is_the_reason_and_never_zero(why):
    previous = None if why is NoOpenInterest.NO_SESSION else PREVIOUS

    activity = options_activity(
        SESSION, [contract("C", volume=5)], settled=None, before=why, previous_session=previous, earlier_totals=[]
    )

    assert (activity.open_interest, activity.open_interest_session) == (why, previous)
    assert activity.before is why


def test_the_graph_by_strike_adds_up_every_expiry_and_leaves_out_what_did_not_trade():
    chain = [
        contract("C", 45.0, volume=30), contract("C", 45.0, LATER, volume=10), contract("P", 35.0, volume=20),
        contract("P", 45.0, volume=5), contract("C", 50.0),
    ]

    graph = strikes_graph(chain)

    assert graph == StrikesGraph((StrikeVolume(35.0, 0, 20), StrikeVolume(45.0, 40, 5)), price=40.0, outside=0)


def test_the_graph_by_strike_leaves_a_far_strike_with_next_to_nothing_off_and_counts_it():
    chain = [
        contract("P", 1.0, volume=9), contract("C", 40.0, volume=990), contract("C", 41.0, volume=990),
        contract("C", 400.0, volume=11), contract("P", 40.0, volume=50),
    ]

    graph = strikes_graph(chain)

    assert [s.strike for s in graph.strikes] == [40.0, 41.0]
    assert graph.outside == 20
    assert graph.price == 40.0


def test_a_chain_with_no_contract_traded_has_no_graph_by_strike():
    assert strikes_graph([contract("C"), contract("P")]) is None


def test_the_graph_by_strike_always_draws_the_strike_with_the_most_of_each_side():
    chain = [
        contract("P", 5.0, volume=90), contract("P", 40.0, volume=5), contract("C", 40.0, volume=10_000),
        contract("C", 41.0, volume=10_000),
    ]

    graph = strikes_graph(chain)

    assert [s.strike for s in graph.strikes] == [5.0, 40.0, 41.0]
    assert graph.outside == 0
