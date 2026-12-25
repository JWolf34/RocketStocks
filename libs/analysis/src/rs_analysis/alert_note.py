"""The maths behind a Popularity Alert's conclusion, pure and deterministic: whether its
mentions are at a three-month high, and how far its price has moved for that stock.

A price move is held against the stock's typical daily move (the Outcomes definition)
measured on the sessions before the move's own day, so the move never widens it.
"""

from collections.abc import Mapping, Sequence
from datetime import date, datetime
from enum import StrEnum

from rs_analysis.outcomes import (
    TYPICAL_SESSIONS,
    SessionGrid,
    align,
    unadjusted_split,
    usable,
)
from rs_analysis.popularity import chart_start
from rs_analysis.price import Gap, Missing, typical_move_ending
from rs_domain import StoredDailyBar, eastern_day

# A move of up to this many typical moves is barely a move, and from that many it is notable.
BARELY_MOVED = 1.0
NOTABLE_MOVE = 2.0


class PriceResponse(StrEnum):
    BARELY_MOVED = "barely_moved"
    MOVED = "moved"
    NOTABLE = "notable"
    # The notable move came in the session before.
    MOVED_FIRST = "moved_first"
    # There is a change, and no typical move to hold it against.
    UNJUDGED = "unjudged"
    MISSING = "missing"


def covers_three_months(begins: datetime | None, day: date) -> bool:
    """Whether polls stored since `begins`, the first of them, cover the three months ending on `day`."""
    return begins is not None and eastern_day(begins) <= chart_start(day)


def three_month_high(
    mentions: int, highs: Mapping[date, int], begins: datetime | None, day: date
) -> bool:
    """Whether `mentions` on `day` is at least every reading of the three months ending then.
    `highs` holds each polled day's highest reading; `begins` is the first stored poll, and
    a history shorter than the three months cannot say."""
    if not covers_three_months(begins, day):
        return False
    return mentions >= max(highs.values(), default=mentions)


def typical_move_before(
    stock: Sequence[StoredDailyBar], benchmark: Sequence[StoredDailyBar], day: date
) -> float | Gap:
    """The stock's typical daily move against the benchmark over the sessions before `day`."""
    days = sorted({bar.session_date for bar in (*stock, *benchmark) if bar.session_date < day})
    if not days:
        return Gap(Missing.SHORT_MOVE_HISTORY)
    grid = SessionGrid(tuple(days))
    aligned, against = align(grid, stock), align(grid, benchmark)
    end = len(days)
    first = end - TYPICAL_SESSIONS
    if unadjusted_split(aligned, slice(max(first - 1, 0), end)):
        return Gap(Missing.SUSPECTED_SPLIT)
    return typical_move_ending(aligned, against, end)


def session_change(stock: Sequence[StoredDailyBar], session: date, previous: date) -> float | Gap:
    """The stock's close-to-close move on `session`, `previous` being the session before it."""
    grid = SessionGrid((previous, session))
    aligned = align(grid, stock)
    for index, day in enumerate(grid.days):
        if not usable(float(aligned.close[index])):
            return Gap(Missing.NO_BAR, day)
    if unadjusted_split(aligned, slice(0, 2)):
        return Gap(Missing.SUSPECTED_SPLIT)
    return float(aligned.close[1] / aligned.close[0]) - 1.0


def move_size(change: float | Gap | None, typical: float | Gap) -> float | None:
    """How many typical moves `change` is; None without both."""
    if not isinstance(change, float) or isinstance(typical, Gap):
        return None
    # Rounded, so that a move of exactly a multiple of typical is judged as that multiple.
    return round(abs(change) / typical, 9)


def price_response(change: float | None, size: float | None, size_before: float | None) -> PriceResponse:
    """What to say of the price: its change now, that change in typical moves, and the
    session before's in typical moves."""
    if size is not None and size >= NOTABLE_MOVE:
        return PriceResponse.NOTABLE
    if size_before is not None and size_before >= NOTABLE_MOVE:
        return PriceResponse.MOVED_FIRST
    if change is None:
        return PriceResponse.MISSING
    if size is None:
        return PriceResponse.UNJUDGED
    return PriceResponse.BARELY_MOVED if size <= BARELY_MOVED else PriceResponse.MOVED
