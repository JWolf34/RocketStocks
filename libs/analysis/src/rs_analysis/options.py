"""A Report's options maths: what one evening chain says about a stock, pure and deterministic.

- Contracts traded are the chain's volume, calls and puts, counted against the median of
  the NORMAL_VOLUME_SESSIONS before it. The caller passes one total for each of those
  sessions whose chain was observed, so a Tombstone is never a zero.
- Total open interest is the morning's settled figure when there is one, else the chain's
  own, which was settled for the session before.
- The priced-in move is the at-the-money call plus put over the stock's price, on the first
  expiry at least PRICED_IN_DAYS after the chain's session. Each leg is the middle of its
  bid and ask. Adjusted (non-standard) contracts are left out, having other deliverables.
"""

from collections.abc import Iterable, Sequence
from dataclasses import dataclass
from datetime import date, timedelta
from enum import StrEnum

import numpy as np

from rs_analysis.price import MIN_NORMAL_VOLUME_SESSIONS
from rs_domain import OpenInterest, OptionContract

PRICED_IN_DAYS = 7
# The widest the two quotes may be, together, as a share of the two middles together.
MAX_SPREAD = 0.5
MOST_TRADED = 3


class NoPricedIn(StrEnum):
    NO_EXPIRY = "no_expiry"
    NO_STOCK_PRICE = "no_stock_price"
    NO_QUOTE = "no_quote"
    WIDE_QUOTE = "wide_quote"


@dataclass(frozen=True)
class PricedIn:
    """`move` is a share of the stock's price, or why there is none; `expiry` is None only
    when no expiry is far enough out."""

    move: float | NoPricedIn
    expiry: date | None


@dataclass(frozen=True)
class CallsAndPuts:
    calls: int
    puts: int


@dataclass(frozen=True)
class OptionsActivity:
    traded: CallsAndPuts
    # Contracts traded in a normal session; None with too few sessions to say.
    normal: float | None
    open_interest: CallsAndPuts
    # The session the open interest settled for; None when the chain's own is shown and
    # the session before the chain's is not known.
    open_interest_session: date | None
    priced_in: PricedIn
    # At most MOST_TRADED contracts that traded, most first.
    most_traded: tuple[OptionContract, ...]


def priced_in_move(contracts: Sequence[OptionContract], session: date) -> PricedIn:
    """The move the chain of `session` priced in."""
    earliest = session + timedelta(days=PRICED_IN_DAYS)
    standard = [c for c in contracts if not c.non_standard and c.expiry >= earliest]
    if not standard:
        return PricedIn(NoPricedIn.NO_EXPIRY, None)
    expiry = min(c.expiry for c in standard)
    nearest = [c for c in standard if c.expiry == expiry]
    price = nearest[0].underlying_price
    if price is None:
        return PricedIn(NoPricedIn.NO_STOCK_PRICE, expiry)
    strike = min((c.strike for c in nearest), key=lambda s: (abs(s - price), s))
    legs = {c.put_call: c for c in nearest if c.strike == strike}
    if len(legs) < 2 or any(c.bid <= 0 or c.ask < c.bid for c in legs.values()):
        return PricedIn(NoPricedIn.NO_QUOTE, expiry)
    middle = sum(c.bid + c.ask for c in legs.values()) / 2
    spread = sum(c.ask - c.bid for c in legs.values())
    if spread > MAX_SPREAD * middle:
        return PricedIn(NoPricedIn.WIDE_QUOTE, expiry)
    return PricedIn(middle / price, expiry)


def options_activity(
    session: date,
    contracts: Sequence[OptionContract],
    *,
    settled: Sequence[OpenInterest] | None,
    previous_session: date | None,
    earlier_totals: Sequence[int],
) -> OptionsActivity:
    """What the chain of `session` says. `settled` is the morning's open interest for that
    session, None until there is one; `previous_session` is the one before it, and
    `earlier_totals` the contracts traded in each observed session before it."""
    interest: list[tuple[str | None, int]]
    if settled is None:
        interest = [(c.put_call, c.open_interest) for c in contracts]
    else:
        side = {c.option_symbol: c.put_call for c in contracts}
        # A contract listed since the chain has no open interest yet, so none is missed.
        interest = [(side.get(row.option_symbol), row.open_interest) for row in settled]
    traded = sorted((c for c in contracts if c.volume > 0), key=lambda c: (-c.volume, c.expiry, c.strike, c.put_call))
    enough = len(earlier_totals) >= MIN_NORMAL_VOLUME_SESSIONS
    return OptionsActivity(
        traded=_split((c.put_call, c.volume) for c in contracts),
        normal=float(np.median(earlier_totals)) if enough else None,
        open_interest=_split(interest),
        open_interest_session=previous_session if settled is None else session,
        priced_in=priced_in_move(contracts, session),
        most_traded=tuple(traded[:MOST_TRADED]),
    )


def _split(counts: Iterable[tuple[str | None, int]]) -> CallsAndPuts:
    totals = {"C": 0, "P": 0}
    for side, count in counts:
        if side is not None:
            totals[side] += count
    return CallsAndPuts(totals["C"], totals["P"])
