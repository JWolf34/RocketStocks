"""The account maths of paper trading: an account worked out from its record of fills.

Money is exact: every amount is a Decimal, and no cash is ever rounded.
"""

from collections.abc import Iterable, Mapping
from dataclasses import dataclass
from decimal import Decimal

from rs_domain import PaperFill, TradeSide

STARTING_CASH = Decimal(10_000)


@dataclass(frozen=True)
class Holding:
    shares: int
    average_price: Decimal  # of the shares still held; a sell does not change it


@dataclass(frozen=True)
class Account:
    cash: Decimal
    holdings: Mapping[str, Holding]

    def shares_of(self, symbol: str) -> int:
        holding = self.holdings.get(symbol)
        return 0 if holding is None else holding.shares


def rebuild_account(fills: Iterable[PaperFill]) -> Account:
    """The account after `fills`, given in the order they were made; with none, the
    starting cash and nothing held."""
    cash = STARTING_CASH
    holdings: dict[str, Holding] = {}
    for fill in fills:
        held = holdings.get(fill.symbol, Holding(0, Decimal(0)))
        amount = fill.price * fill.shares
        if fill.side is TradeSide.BUY:
            cash -= amount
            shares = held.shares + fill.shares
            holdings[fill.symbol] = Holding(shares, (held.average_price * held.shares + amount) / shares)
        else:
            cash += amount
            shares = held.shares - fill.shares
            if shares:
                holdings[fill.symbol] = Holding(shares, held.average_price)
            else:
                del holdings[fill.symbol]
    return Account(cash, holdings)


def account_value(account: Account, prices: Mapping[str, Decimal]) -> Decimal:
    """Cash plus every holding at its price; `prices` has one for each stock held."""
    return account.cash + sum(
        (prices[symbol] * holding.shares for symbol, holding in account.holdings.items()), Decimal(0)
    )


def account_return(value: Decimal) -> Decimal:
    """The return of an account worth `value`, as a fraction of the starting cash."""
    return value / STARTING_CASH - 1
