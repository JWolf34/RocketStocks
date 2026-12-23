"""The account worked out from a record of fills."""

from datetime import UTC, datetime
from decimal import Decimal

from rs_analysis.paper import (
    STARTING_CASH,
    Holding,
    account_return,
    account_value,
    rebuild_account,
)
from rs_domain import PaperFill, TradeSide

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


def test_value_and_return_at_given_prices():
    account = rebuild_account([buy("AAA", 10, "100"), buy("BBB", 5, "20")])
    value = account_value(account, {"AAA": Decimal("150"), "BBB": Decimal("10")})
    assert value == Decimal("10450")
    assert account_return(value) == Decimal("0.045")
