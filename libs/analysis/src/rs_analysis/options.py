"""A Report's options maths: what one evening chain says about a stock, pure and deterministic.

- Contracts traded are the chain's volume, calls and puts, counted against the median of
  the NORMAL_VOLUME_SESSIONS before it. The caller passes one total for each of those
  sessions whose chain was observed, so a Tombstone is never a zero.
- Open interest is only ever the morning pass's. The totals are those it settled for the
  chain's session, or for the session before until it has. Each of the most traded
  contracts is compared with the session before's, from before the chain's trades. What
  is missing is named, never 0.
- The priced-in move is the at-the-money call plus put over the stock's price, on the first
  expiry at least PRICED_IN_DAYS after the chain's session. Each leg is the middle of its
  bid and ask. Adjusted (non-standard) contracts are left out, having other deliverables.
"""

from collections.abc import Iterable, Mapping, Sequence
from dataclasses import dataclass
from datetime import date, timedelta
from enum import StrEnum
from itertools import accumulate

import numpy as np

from rs_analysis.price import MIN_NORMAL_VOLUME_SESSIONS
from rs_domain import OpenInterest, OptionContract

PRICED_IN_DAYS = 7
# The widest the two quotes may be, together, as a share of the two middles together.
MAX_SPREAD = 0.5
MOST_TRADED = 3
# The most volume a graph by strike leaves off each end, as a share of the chain's, so a few
# far contracts do not squeeze the rest.
OFF_GRAPH = 0.01


class NoPricedIn(StrEnum):
    NO_EXPIRY = "no_expiry"
    NO_STOCK_PRICE = "no_stock_price"
    NO_QUOTE = "no_quote"
    WIDE_QUOTE = "wide_quote"


class NoOpenInterest(StrEnum):
    """Why there is no open interest for the session before a chain's."""

    NO_SESSION = "no_session"
    NO_RECORD = "no_record"
    NOT_FETCHED = "not_fetched"
    NO_CONTRACTS = "no_contracts"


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
    # The totals, and the session the morning pass settled them for (None when the session
    # before the chain's is wanted and not known).
    open_interest: CallsAndPuts | NoOpenInterest
    open_interest_session: date | None
    priced_in: PricedIn
    # At most MOST_TRADED contracts that traded, most first.
    most_traded: tuple[OptionContract, ...]
    # What the morning pass settled for the session before, by option symbol, and that
    # session. A contract it did not list has no entry.
    before: Mapping[str, int] | NoOpenInterest
    before_session: date | None


@dataclass(frozen=True)
class StrikeVolume:
    strike: float
    calls: int
    puts: int


@dataclass(frozen=True)
class StrikesGraph:
    """What a graph of one chain's contracts traded by strike draws, over every expiry."""

    strikes: tuple[StrikeVolume, ...]  # those that traded, lowest first
    price: float | None  # the stock's, as the chain has it
    outside: int  # contracts traded at strikes left off either end


def strikes_graph(contracts: Sequence[OptionContract]) -> StrikesGraph | None:
    """The graph of a chain by strike; None when no contract traded."""
    traded: dict[float, dict[str, int]] = {}
    for c in contracts:
        if c.volume > 0:
            traded.setdefault(c.strike, {"C": 0, "P": 0})[c.put_call] += c.volume
    if not traded:
        return None
    strikes = [StrikeVolume(strike, sides["C"], sides["P"]) for strike, sides in sorted(traded.items())]
    total = sum(s.calls + s.puts for s in strikes)
    low, high = (
        sum(passed <= total * OFF_GRAPH for passed in accumulate(s.calls + s.puts for s in end))
        for end in (strikes, strikes[::-1])
    )
    # The strike with the most of either side is always drawn, however little that is of all.
    for side in ([s.calls for s in strikes], [s.puts for s in strikes]):
        if most := max(side):
            at = side.index(most)
            low, high = min(low, at), min(high, len(strikes) - 1 - at)
    kept = tuple(strikes[low : len(strikes) - high])
    price = next((c.underlying_price for c in contracts if c.underlying_price is not None), None)
    return StrikesGraph(kept, price, total - sum(s.calls + s.puts for s in kept))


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
    before: Sequence[OpenInterest] | NoOpenInterest,
    previous_session: date | None,
    earlier_totals: Sequence[int],
) -> OptionsActivity:
    """What the chain of `session` says. `settled` is the morning's open interest for that
    session, None until there is one; `before` is the one for `previous_session`, or why
    there is none; `earlier_totals` are the contracts traded in each observed session
    before `session`."""
    interest = before if settled is None else settled
    traded = sorted((c for c in contracts if c.volume > 0), key=lambda c: (-c.volume, c.expiry, c.strike, c.put_call))
    enough = len(earlier_totals) >= MIN_NORMAL_VOLUME_SESSIONS
    return OptionsActivity(
        traded=_split((c.put_call, c.volume) for c in contracts),
        normal=float(np.median(earlier_totals)) if enough else None,
        open_interest=(
            interest
            if isinstance(interest, NoOpenInterest)
            else _split((row.put_call, row.open_interest) for row in interest)
        ),
        open_interest_session=previous_session if settled is None else session,
        priced_in=priced_in_move(contracts, session),
        most_traded=tuple(traded[:MOST_TRADED]),
        before=before if isinstance(before, NoOpenInterest) else {r.option_symbol: r.open_interest for r in before},
        before_session=previous_session,
    )


def _split(counts: Iterable[tuple[str, int]]) -> CallsAndPuts:
    totals = {"C": 0, "P": 0}
    for side, count in counts:
        totals[side] += count
    return CallsAndPuts(totals["C"], totals["P"])
