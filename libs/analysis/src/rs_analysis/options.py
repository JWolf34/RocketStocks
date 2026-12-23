"""A Report's options maths: what one evening chain says about a stock, pure and deterministic.

- Contracts traded are the chain's volume, calls and puts, counted against the median of
  the NORMAL_VOLUME_SESSIONS before it. The caller passes one total for each of those
  sessions whose chain was observed, so a Tombstone is never a zero.
- Open interest is only ever what a morning pass settled. The totals are the chain's own
  session's once it has settled, and the session before's until then. Each most traded
  contract is compared with the session before's, from before the chain's trades. Where
  there is none the reason is given, never a 0.
- The priced-in move is the at-the-money call plus put over the stock's price, on the first
  expiry at least PRICED_IN_DAYS after the chain's session. Each leg is the middle of its
  bid and ask. Adjusted (non-standard) contracts are left out, having other deliverables.
"""

from collections.abc import Iterable, Mapping, Sequence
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


class NoOpenInterest(StrEnum):
    """Why a session's settled open interest cannot be shown for a stock."""

    UNKNOWN_SESSION = "unknown_session"  # which session came before is not known
    NOT_STORED = "not_stored"  # the morning pass has no record of the stock
    NOT_FETCHED = "not_fetched"
    NO_CONTRACTS = "no_contracts"  # the morning pass saw none of the chain's contracts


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
class OpenInterestTotal:
    """`total` is what settled for `session`, or why there is none; `session` is None only
    when it is not known."""

    session: date | None
    total: CallsAndPuts | NoOpenInterest


@dataclass(frozen=True)
class TradedContract:
    contract: OptionContract
    # What settled for the session before the chain's; None when nothing did for this contract.
    open_interest: int | None


@dataclass(frozen=True)
class OptionsActivity:
    traded: CallsAndPuts
    # Contracts traded in a normal session; None with too few sessions to say.
    normal: float | None
    # The chain's own session's once settled, until then the same as `open_interest_before`.
    open_interest: OpenInterestTotal
    # The session before's, which the most traded contracts are compared with.
    open_interest_before: OpenInterestTotal
    priced_in: PricedIn
    # At most MOST_TRADED contracts that traded, most first.
    most_traded: tuple[TradedContract, ...]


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
    settled: Sequence[OpenInterest] | NoOpenInterest,
    previous_session: date | None,
    settled_before: Sequence[OpenInterest] | NoOpenInterest,
    earlier_totals: Sequence[int],
) -> OptionsActivity:
    """What the chain of `session` says. `settled` is the open interest the morning pass
    settled for that session and `settled_before` for `previous_session`, the one before it,
    or why there is none; `earlier_totals` are the contracts traded in each observed session
    before it."""
    side = {c.option_symbol: c.put_call for c in contracts}
    own = _total(session, settled, side)
    before = _total(previous_session, settled_before, side)
    held = {} if isinstance(settled_before, NoOpenInterest) else {i.option_symbol: i.open_interest for i in settled_before}
    traded = sorted((c for c in contracts if c.volume > 0), key=lambda c: (-c.volume, c.expiry, c.strike, c.put_call))
    enough = len(earlier_totals) >= MIN_NORMAL_VOLUME_SESSIONS
    return OptionsActivity(
        traded=_split((c.put_call, c.volume) for c in contracts),
        normal=float(np.median(earlier_totals)) if enough else None,
        open_interest=before if isinstance(own.total, NoOpenInterest) else own,
        open_interest_before=before,
        priced_in=priced_in_move(contracts, session),
        most_traded=tuple(TradedContract(c, held.get(c.option_symbol)) for c in traded[:MOST_TRADED]),
    )


def _total(
    session: date | None, settled: Sequence[OpenInterest] | NoOpenInterest, side: Mapping[str, str]
) -> OpenInterestTotal:
    if isinstance(settled, NoOpenInterest):
        return OpenInterestTotal(session, settled)
    # A contract only one of the two holds was listed or expired between them.
    shared = [(side[i.option_symbol], i.open_interest) for i in settled if i.option_symbol in side]
    return OpenInterestTotal(session, _split(shared) if shared else NoOpenInterest.NO_CONTRACTS)


def _split(counts: Iterable[tuple[str, int]]) -> CallsAndPuts:
    totals = {"C": 0, "P": 0}
    for side, count in counts:
        totals[side] += count
    return CallsAndPuts(totals["C"], totals["P"])
