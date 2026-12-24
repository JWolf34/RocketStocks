"""The account worked out from a record of fills, splits and closed positions."""

from datetime import UTC, date, datetime, time, timedelta
from decimal import Decimal

import pytest

from rs_analysis.paper import (
    STARTING_CASH,
    Holding,
    PriceSource,
    account_return,
    against_spy,
    cash_set_aside,
    held_price,
    latest_fills,
    market_price,
    rebuild_account,
    shares_set_aside,
    value_account,
)
from rs_domain import (
    ClosedPosition,
    IntradayReading,
    PaperFill,
    PaperSplit,
    PaperTradeRequest,
    ReadingOrigin,
    SplitHold,
    StoredDailyBar,
    TradeSide,
    TradeState,
)

AT = datetime(2026, 7, 6, 14, 30, tzinfo=UTC)


def fill(side: TradeSide, symbol: str, shares: int, price: str, request_id: int = 1) -> PaperFill:
    return PaperFill(
        request_id=request_id,
        player_id=7,
        symbol=symbol,
        side=side,
        shares=shares,
        price=Decimal(price),
        traded_at=AT,
        filled_at=AT,
    )


def buy(symbol: str, shares: int, price: str) -> PaperFill:
    return fill(TradeSide.BUY, symbol, shares, price)


def sell(symbol: str, shares: int, price: str) -> PaperFill:
    return fill(TradeSide.SELL, symbol, shares, price)


def test_an_account_with_no_fills_holds_the_starting_cash_and_nothing_else():
    account = rebuild_account([])
    assert (account.cash, dict(account.holdings)) == (STARTING_CASH, {})
    assert account.shares_of("AAA") == 0


def test_cash_and_holdings_follow_the_fills():
    account = rebuild_account(
        [buy("AAA", 10, "100"), buy("AAA", 30, "200"), sell("AAA", 20, "300"), buy("BBB", 1, "0.0001")]
    )
    assert account.cash == Decimal("8999.9999")
    assert account.holdings == {
        "AAA": Holding(20, Decimal("175")),  # the average of the buys, which a sell leaves alone
        "BBB": Holding(1, Decimal("0.0001")),
    }


def test_money_is_exact():
    # Ten cents a hundred times is not ten dollars in binary floating point.
    account = rebuild_account([buy("AAA", 1, "0.1") for _ in range(100)])
    assert account.cash == Decimal("9990")


def test_selling_everything_ends_the_holding_and_a_later_buy_starts_its_average_again():
    fills = [buy("AAA", 3, "10"), sell("AAA", 3, "12"), buy("AAA", 1, "50")]
    assert rebuild_account(fills[:2]).holdings == {}
    assert rebuild_account(fills).holdings == {"AAA": Holding(1, Decimal("50"))}


def test_an_account_rebuilt_from_its_record_is_the_same_account():
    record = [buy("AAA", 7, "13.37"), sell("AAA", 2, "14.01"), buy("BBB", 5, "99.99")]
    first = rebuild_account(record)
    again = rebuild_account(PaperFill.model_validate(f.model_dump()) for f in record)
    assert again == first
    assert first.cash == STARTING_CASH - Decimal("93.59") + Decimal("28.02") - Decimal("499.95")


def test_value_and_return_at_the_latest_prices():
    record = [buy("AAA", 10, "100"), buy("BBB", 5, "20")]
    later = AT + timedelta(hours=1)
    readings = {"AAA": reading(150.0, later), "BBB": reading(10.0, later, "BBB")}
    value = value_account(record, readings, {}, TODAY, {}).value
    assert value == Decimal("10450")
    assert account_return(value) == Decimal("0.045")


TODAY, YESTERDAY = date(2026, 7, 6), date(2026, 7, 2)


def reading(price: float, at: datetime, symbol: str = "AAA") -> IntradayReading:
    return IntradayReading(
        polled_at=at,
        symbol=symbol,
        price=price,
        previous_close=None,
        volume=1,
        quote_time=at,
        origin=ReadingOrigin.LIVE,
    )


def close(price: float, day: date) -> StoredDailyBar:
    return StoredDailyBar(
        symbol="AAA",
        session_date=day,
        open=price,
        high=price,
        low=price,
        close=price,
        volume=1,
        fetched_at=AT,
        adjusted=True,
    )


@pytest.mark.parametrize(
    ("read", "closed", "source", "amount"),
    [
        (None, None, PriceSource.FILL, "10"),
        (reading(11.5, AT + timedelta(minutes=3)), None, PriceSource.READING, "11.5"),
        (reading(11.5, AT - timedelta(minutes=3)), None, PriceSource.FILL, "10"),
        (None, close(12.25, TODAY), PriceSource.CLOSE, "12.25"),
        (None, close(12.25, YESTERDAY), PriceSource.FILL, "10"),
        (reading(11.5, AT + timedelta(minutes=3)), close(12.25, TODAY), PriceSource.CLOSE, "12.25"),
        (reading(11.5, AT + timedelta(minutes=3)), close(12.25, YESTERDAY), PriceSource.READING, "11.5"),
    ],
)
def test_the_price_is_the_newest_of_reading_close_and_fill(read, closed, source, amount):
    price = held_price(fill(TradeSide.BUY, "AAA", 1, "10"), read, closed, TODAY)

    assert (price.source, price.amount, price.old) == (source, Decimal(amount), False)
    assert price.unstored is (read is None and closed is None)


def test_a_price_from_before_the_latest_session_is_old():
    bought = fill(TradeSide.BUY, "AAA", 1, "10")

    assert held_price(bought, None, None, TODAY + timedelta(days=1)).old
    assert held_price(bought, None, close(9, TODAY), TODAY + timedelta(days=1)).old
    assert not held_price(bought, None, None, None).old


def test_an_account_is_valued_with_its_largest_holding_first():
    fills = [buy("BBB", 2, "20"), buy("AAA", 10, "100")]

    account = value_account(fills, {"AAA": reading(90.0, AT + timedelta(minutes=3))}, {}, TODAY, {})

    assert [(h.symbol, h.value, h.gain) for h in account.holdings] == [
        ("AAA", Decimal("900.0"), Decimal("-100.0")),
        ("BBB", Decimal("40"), Decimal("0")),
    ]
    assert account.holdings[0].gain_share == Decimal("-0.1")
    assert account.value == account.cash + Decimal("940")


@pytest.mark.parametrize(
    ("minutes", "spy", "excess"),
    [
        (15, "630", "-0.05"),  # SPY's reading since the fill: up 5% against an account that is flat
        (-15, "600", "0"),  # the fill is newer than it, so SPY has not moved yet
    ],
)
def test_an_account_is_compared_with_spy_from_its_first_fill(minutes, spy, excess):
    first = buy("NVDA", 10, "100").model_copy(update={"spy_price": Decimal("600")})
    account = value_account([first], {}, {}, None, {})

    against = against_spy(account, first, {"SPY": reading(630.0, AT + timedelta(minutes=minutes), "SPY")}, {}, None, {})

    assert against is not None
    assert (against.price.amount, against.excess) == (Decimal(spy), Decimal(excess))


def test_spys_price_at_the_opening_is_dated_when_the_account_filled():
    # The stock last traded well before the fill; SPY was quoted as the account filled.
    first = buy("NVDA", 10, "100").model_copy(
        update={"spy_price": Decimal("600"), "filled_at": AT + timedelta(minutes=30)}
    )
    account = value_account([first], {}, {}, None, {})
    between = {"SPY": reading(630.0, AT + timedelta(minutes=15), "SPY")}

    against = against_spy(account, first, between, {}, None, {})

    assert against is not None
    assert (against.price.amount, against.excess) == (Decimal("600"), 0)


@pytest.mark.parametrize(
    ("start", "readings"),
    [
        (None, {"SPY": reading(630.0, AT, "SPY")}),  # the first fill stored no price of SPY
        (Decimal("600"), {}),  # no price of SPY is stored since
    ],
)
def test_an_account_is_not_compared_when_a_price_of_spy_is_missing(start, readings):
    first = buy("NVDA", 10, "100").model_copy(update={"spy_price": start})

    assert against_spy(value_account([first], {}, {}, None, {}), first, readings, {}, None, {}) is None


def test_the_last_stored_price_is_the_newest_of_reading_and_close():
    assert market_price(None, None) is None
    assert market_price(reading(11.5, AT), close(12.25, YESTERDAY)).amount == Decimal("11.5")
    assert market_price(reading(11.5, AT), close(12.25, TODAY)).amount == Decimal("12.25")


def waiting(side: TradeSide, symbol: str, shares: int, set_aside: str | None = None) -> PaperTradeRequest:
    return PaperTradeRequest(
        id=1,
        player_id=1,
        requested_at=AT,
        symbol=symbol,
        side=side,
        shares=shares,
        state=TradeState.WAITING,
        opens_at=AT,
        set_aside=None if set_aside is None else Decimal(set_aside),
    )


def test_waiting_buys_set_cash_aside_and_waiting_sells_shares():
    trades = [
        waiting(TradeSide.BUY, "AAA", 3, "30.3"),
        waiting(TradeSide.BUY, "BBB", 1, "0.1"),
        waiting(TradeSide.SELL, "AAA", 4),
        waiting(TradeSide.SELL, "AAA", 2),
        waiting(TradeSide.SELL, "BBB", 9),
    ]

    assert cash_set_aside(trades) == Decimal("30.4")
    assert shares_set_aside(trades, "AAA") == 6
    assert (cash_set_aside([]), shares_set_aside([], "AAA")) == (0, 0)


def closed(symbol: str, shares: int, price: str) -> ClosedPosition:
    return ClosedPosition(
        player_id=7,
        symbol=symbol,
        shares=shares,
        price=Decimal(price),
        price_day=date(2026, 7, 6),
        closed_at=AT + timedelta(days=7),
    )


def test_a_closed_position_pays_its_shares_into_cash():
    record = [buy("AAA", 10, "20"), buy("BBB", 1, "100"), closed("AAA", 10, "25.5")]

    account = rebuild_account(record)

    assert account.cash == STARTING_CASH - 200 - 100 + 255
    assert account.holdings == {"BBB": Holding(1, Decimal(100))}


def test_a_stock_bought_again_after_its_position_was_closed_starts_its_average_again():
    record = [buy("AAA", 10, "20"), closed("AAA", 10, "30"), buy("AAA", 2, "50")]

    assert rebuild_account(record).holdings == {"AAA": Holding(2, Decimal(50))}


def test_a_closed_position_is_valued_as_cash():
    account = value_account([buy("AAA", 10, "20"), closed("AAA", 10, "25")], {}, {}, None, {})

    assert account.holdings == ()
    assert account.value == account.cash == STARTING_CASH + 50


def split(new: int, old: int, price: str = "10", symbol: str = "AAA", day: date = date(2026, 7, 7)) -> PaperSplit:
    return PaperSplit(symbol=symbol, day=day, new_shares=new, old_shares=old, price=Decimal(price))


def test_a_split_changes_the_shares_and_the_purchase_price_and_no_cash():
    account = rebuild_account([buy("AAA", 10, "20"), split(2, 1)])

    assert account.holdings == {"AAA": Holding(20, Decimal(10))}
    assert account.cash == STARTING_CASH - 200


def test_a_reverse_split_pays_its_part_share_in_cash():
    account = rebuild_account([buy("AAA", 25, "2"), split(1, 10, "21")])

    assert account.holdings == {"AAA": Holding(2, Decimal(20))}
    assert account.cash == STARTING_CASH - 50 + Decimal("10.5")


def test_a_reverse_split_can_leave_no_share():
    account = rebuild_account([buy("AAA", 5, "2"), split(1, 10, "21")])

    assert (dict(account.holdings), account.cash) == ({}, STARTING_CASH - 10 + Decimal("10.5"))


def test_a_sale_at_the_new_price_of_more_than_the_split_leaves_pays_only_for_those_left():
    # 20 shares bought at $2 are 2 after the split; all 20 were sold at the new $20 first.
    account = rebuild_account([buy("AAA", 20, "2"), split(1, 10, "20"), sell("AAA", 20, "20")])

    assert (dict(account.holdings), account.cash) == ({}, STARTING_CASH)


def test_a_split_touches_no_holding_of_another_stock():
    assert rebuild_account([buy("BBB", 1, "20"), split(2, 1)]).holdings == {"BBB": Holding(1, Decimal(20))}


def test_spys_starting_price_is_split_for_an_account_that_holds_no_spy():
    first = buy("NVDA", 10, "100").model_copy(update={"spy_price": Decimal("600")})

    assert rebuild_account([first, split(2, 1, symbol="SPY")]).spy_start == 300
    # A split before the account opened is already in the price it opened at.
    assert rebuild_account([split(2, 1, symbol="SPY"), first]).spy_start == 600


def test_a_fills_price_is_restated_for_a_split_since():
    assert latest_fills([buy("AAA", 10, "20"), split(2, 1)])["AAA"].price == 10


def test_a_stock_on_hold_is_valued_at_its_last_good_price():
    hold = SplitHold(symbol="AAA", day=TODAY, price=Decimal(100), price_day=TODAY - timedelta(days=1))

    before = AT - timedelta(days=1)
    held_before = buy("AAA", 10, "90").model_copy(update={"traded_at": before, "filled_at": before})

    account = value_account([held_before], {"AAA": reading(50.0, AT)}, {}, TODAY, {"AAA": hold})

    [holding] = account.holdings
    assert (holding.price.amount, holding.price.day, holding.price.on_hold) == (100, hold.price_day, True)
    assert holding.price.old


def test_only_the_opening_fill_gives_spys_starting_price():
    later = buy("BBB", 1, "20").model_copy(update={"spy_price": Decimal("600")})

    assert rebuild_account([buy("AAA", 1, "20"), later]).spy_start is None


def _on(day: date, event: PaperFill) -> PaperFill:
    moment = datetime.combine(day, time(15), tzinfo=UTC)
    return event.model_copy(update={"traded_at": moment, "filled_at": moment})


HOLD_DAY = date(2026, 7, 6)
BEFORE_HOLD = date(2026, 7, 2)


@pytest.mark.parametrize(
    ("record", "value"),
    [
        # Ten held from before at the last good 100, a hundred bought that morning at 53.
        ([_on(BEFORE_HOLD, buy("AAA", 10, "90")), _on(HOLD_DAY, buy("AAA", 100, "53"))], 6300),
        ([_on(HOLD_DAY, buy("AAA", 100, "53"))], 5300),
        # What was bought and sold again that day leaves only the older shares.
        (
            [
                _on(BEFORE_HOLD, buy("AAA", 10, "90")),
                _on(HOLD_DAY, buy("AAA", 100, "53")),
                _on(HOLD_DAY, sell("AAA", 100, "51")),
            ],
            1000,
        ),
        # A sale is taken off that day's buys even when it came first.
        (
            [
                _on(BEFORE_HOLD, buy("AAA", 10, "90")),
                _on(HOLD_DAY, sell("AAA", 10, "51")),
                _on(HOLD_DAY, buy("AAA", 10, "52")),
            ],
            1000,
        ),
    ],
    ids=["both", "bought that day only", "sold again", "sold then bought back"],
)
def test_on_hold_the_shares_bought_since_the_hold_day_keep_their_fill_price(record, value):
    hold = SplitHold(symbol="AAA", day=HOLD_DAY, price=Decimal(100), price_day=BEFORE_HOLD)

    account = value_account(record, {}, {}, HOLD_DAY, {"AAA": hold})

    [holding] = account.holdings
    assert (holding.value, account.value) == (value, account.cash + value)
    assert holding.gain == value - holding.average_price * holding.shares
    assert holding.price.on_hold


def test_spy_on_hold_is_taken_at_the_price_an_account_opened_at_since():
    opening = _on(HOLD_DAY, buy("AAA", 10, "100")).model_copy(update={"spy_price": Decimal(300)})
    hold = SplitHold(symbol="SPY", day=HOLD_DAY, price=Decimal(600), price_day=BEFORE_HOLD)
    account = value_account([opening], {}, {}, HOLD_DAY, {"SPY": hold})

    spy = against_spy(account, opening, {}, {}, HOLD_DAY, {"SPY": hold})

    assert spy is not None
    assert (spy.price.amount, spy.excess) == (300, 0)


def _closed_after_a_split(price: str, price_day: date, recorded_at: datetime) -> list:
    """15 shares, a 1-for-10 split of the 6th and a close of the 8th."""
    closed_at = datetime(2026, 7, 8, 22, 5, tzinfo=UTC)
    return [
        _on(BEFORE_HOLD, buy("AAA", 15, "10")),
        PaperSplit(
            symbol="AAA", day=HOLD_DAY, new_shares=1, old_shares=10, price=Decimal(100), recorded_at=recorded_at
        ),
        ClosedPosition(
            player_id=7, symbol="AAA", shares=15 if recorded_at > closed_at else 1, price=Decimal(price),
            price_day=price_day, closed_at=closed_at,
        ),
    ]


LATER, EARLIER = datetime(2026, 7, 9, tzinfo=UTC), datetime(2026, 7, 7, tzinfo=UTC)


def test_a_split_recorded_after_a_close_at_the_old_price_leaves_what_the_close_paid():
    account = rebuild_account(_closed_after_a_split("12", BEFORE_HOLD, LATER))

    assert (dict(account.holdings), account.cash) == ({}, STARTING_CASH - 150 + 15 * 12)


def test_a_close_at_the_new_price_pays_for_the_new_shares_only():
    # One new share and half of one, paid out by the split, then the one closed at 120.
    account = rebuild_account(_closed_after_a_split("120", HOLD_DAY, LATER))

    assert (dict(account.holdings), account.cash) == ({}, STARTING_CASH - 150 + 50 + 120)


def test_a_close_made_knowing_the_split_pays_the_corrected_shares():
    account = rebuild_account(_closed_after_a_split("120", BEFORE_HOLD, EARLIER))

    assert account.cash == STARTING_CASH - 150 + 50 + 120
