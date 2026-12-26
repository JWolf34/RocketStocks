"""Outcome maths: what a stock did after a case, pure and deterministic.

Everything is measured on a SessionGrid (the exchange sessions in order) and on
daily bars aligned to it, so a missing bar is a gap in an array and never shifts
a horizon.

- Entry is the open of the first session that begins after the case time; the
  h-day exit is the close of the h-th session counting the entry session.
- Excess is the stock's return from the entry open to the exit close minus
  SPY's over the same sessions.
- A stock's typical h-day move is 1.4826 x the median absolute deviation of its
  daily excess moves (close to close, stock minus SPY) over the 250 sessions
  before entry, x sqrt(h). The median absolute deviation is used because a
  squeeze or a crash in the history must not stretch what "typical" means.
  Fewer than MIN_TYPICAL_SESSIONS valid daily moves, or a deviation of zero,
  leave a case without a move size.
- Move size is the absolute excess move over the typical move. The stock's
  ordinary share is the share of its own rolling h-day windows inside those 250
  sessions that moved BIG_MOVE x typical or more, measured the same way as the
  Outcome, so the two shares compare like with like.

A spread of move sizes is the share of them in each bin of SIZE_BIN typical moves, the last
bin open ended. BIG_MOVE is an edge between bins, so the bins from it on add up to the
share of big moves. The spread of ordinary days is the mean of each case's stock's own, as
the ordinary share is.

Bars that are not known to be split-adjusted are guarded: a case whose window
holds a close-to-close jump that looks like a split is excluded, not measured.
"""

import math
from bisect import bisect_right
from collections.abc import Iterable, Sequence
from dataclasses import dataclass
from datetime import date, datetime
from enum import StrEnum
from statistics import fmean, median

import numpy as np
from pydantic import BaseModel, ConfigDict

from rs_domain import StoredDailyBar, TradingCalendar

HORIZONS = (1, 5, 20)

TYPICAL_SESSIONS = 250
MIN_TYPICAL_SESSIONS = 120
# Scales a median absolute deviation to the standard deviation of a normal distribution.
MAD_TO_SIGMA = 1.4826
# A move this many typical moves or more is "big".
BIG_MOVE = 2.0
# The width of a bin of a spread of move sizes, in typical moves, and how many there are.
SIZE_BIN = 0.5
SIZE_BINS = 11  # the last holds 5x and more
BIG_BIN = int(BIG_MOVE / SIZE_BIN)  # the first bin of big moves

# Close-to-close ratios (or their inverses) that look like a split in unadjusted bars.
SPLIT_RATIOS = (2.0, 3.0, 4.0, 5.0, 10.0, 20.0)
SPLIT_TOLERANCE = 0.05


@dataclass(frozen=True)
class SessionGrid:
    """Exchange sessions in order, with each one's open instant (UTC). A grid that only
    aligns bars carries no opens, and `entry_index` needs them."""

    days: tuple[date, ...]
    opens: tuple[datetime, ...] = ()

    @classmethod
    def build(cls, calendar: TradingCalendar, start: date, end: date) -> "SessionGrid":
        days = tuple(calendar.sessions_in_range(start, end))
        return cls(days, tuple(calendar.session_open(day) for day in days))

    def index_of(self, day: date) -> int | None:
        index = bisect_right(self.days, day) - 1
        return index if index >= 0 and self.days[index] == day else None

    def entry_index(self, case_at: datetime) -> int | None:
        """The first session that begins after `case_at`, None when the grid ends before it.
        The grid must start before the case (a case before it would enter session 0)."""
        index = bisect_right(self.opens, case_at)
        return index if index < len(self.opens) else None


@dataclass(frozen=True)
class AlignedBars:
    """One symbol's opens, closes and adjusted flags on a grid; NaN where it has no bar."""

    open: np.ndarray
    close: np.ndarray
    adjusted: np.ndarray


def align(grid: SessionGrid, bars: Iterable[StoredDailyBar]) -> AlignedBars:
    size = len(grid.days)
    opens = np.full(size, np.nan)
    closes = np.full(size, np.nan)
    adjusted = np.ones(size, dtype=bool)
    for bar in bars:
        index = grid.index_of(bar.session_date)
        if index is not None:
            opens[index], closes[index], adjusted[index] = bar.open, bar.close, bar.adjusted
    return AlignedBars(opens, closes, adjusted)


class Status(StrEnum):
    MEASURED = "measured"
    NOT_MATURED = "not_matured"
    # The exit session is due but a bar the measure needs is missing.
    UNPRICED = "unpriced"
    # The bars are not known to be split-adjusted and the window holds a jump that looks like a split.
    SUSPECTED_SPLIT = "suspected_split"


class Measure(BaseModel):
    """One case's Outcome at one horizon."""

    model_config = ConfigDict(frozen=True)

    entry_session: date
    exit_session: date
    stock_return: float
    benchmark_return: float
    excess_return: float
    # None when the stock's history gives no typical move.
    typical_move: float | None
    move_multiple: float | None
    ordinary_share: float | None


@dataclass(frozen=True)
class HorizonResult:
    horizon: int
    status: Status
    measure: Measure | None = None
    # The spread of the stock's ordinary windows, whose share of big moves is the measure's
    # `ordinary_share`; None where that is.
    ordinary_sizes: tuple[float, ...] | None = None


def usable(price: float) -> bool:
    return math.isfinite(price) and price > 0


def split_factor(before: float, after: float) -> float | None:
    """The split ratio (or its inverse) that takes `before` to about `after`, or None when
    the change between them does not look like a split."""
    if not (usable(before) and usable(after)):
        return None
    ratio = after / before
    size = max(ratio, 1.0 / ratio)  # as `unadjusted_split` measures it
    for split in SPLIT_RATIOS:
        if abs(size / split - 1.0) <= SPLIT_TOLERANCE:
            return split if ratio > 1.0 else 1.0 / split
    return None


def holds_split(bars: Sequence[StoredDailyBar]) -> bool:
    """Whether the bars, oldest first, hold what looks like an unadjusted split. A jump across
    a session with no bar is still seen."""
    grid = SessionGrid(tuple(bar.session_date for bar in bars))
    return unadjusted_split(align(grid, bars), slice(None))


def unadjusted_split(bars: AlignedBars, window: slice) -> bool:
    """Whether the bars in `window` are not all known to be split-adjusted and hold a
    close-to-close jump that looks like a split."""
    if bool(np.all(bars.adjusted[window])):
        return False
    closes = bars.close[window]
    with np.errstate(divide="ignore", invalid="ignore"):
        ratio = closes[1:] / closes[:-1]
    ratio = ratio[np.isfinite(ratio) & (ratio > 0)]
    ratio = np.maximum(ratio, 1.0 / ratio)
    return any(bool(np.any(np.abs(ratio / split - 1.0) <= SPLIT_TOLERANCE)) for split in SPLIT_RATIOS)


def daily_excess_moves(stock: AlignedBars, benchmark: AlignedBars, first: int, entry: int) -> np.ndarray:
    """The close-to-close excess moves of sessions [first, entry) that both sides can price."""
    lo = max(first, 1)
    if entry <= lo:
        return np.empty(0)
    with np.errstate(divide="ignore", invalid="ignore"):
        excess = (stock.close[lo:entry] / stock.close[lo - 1 : entry - 1]) - (
            benchmark.close[lo:entry] / benchmark.close[lo - 1 : entry - 1]
        )
    return excess[np.isfinite(excess)]


def typical_daily_move(excess: np.ndarray) -> float | None:
    """1.4826 x the median absolute deviation of the daily excess moves; None for fewer
    than MIN_TYPICAL_SESSIONS of them or a deviation of zero."""
    if excess.size < MIN_TYPICAL_SESSIONS:
        return None
    sigma = MAD_TO_SIGMA * float(np.median(np.abs(excess - np.median(excess))))
    return sigma if sigma > 0 else None


def horizon_move(daily: float, horizon: int) -> float:
    """The typical move over `horizon` sessions, from the typical daily one."""
    return daily * math.sqrt(horizon)


def move_multiple[T: (float, np.ndarray)](excess: T, typical: float) -> T:
    """The size of an excess move in typical moves."""
    return abs(excess) / typical


def size_distribution(multiples: np.ndarray) -> tuple[float, ...]:
    """The share of the move sizes, of which there is at least one, in each bin: from 0 up in
    steps of SIZE_BIN typical moves, each holding its lower edge, the last open ended."""
    bins = np.minimum(multiples // SIZE_BIN, SIZE_BINS - 1).astype(int)
    return tuple((np.bincount(bins, minlength=SIZE_BINS) / multiples.size).tolist())


def big_share(sizes: Sequence[float]) -> float:
    """The share of big moves in a spread of move sizes."""
    return sum(sizes[BIG_BIN:])


def _ordinary_multiples(
    stock: AlignedBars, benchmark: AlignedBars, first: int, entry: int, horizon: int, typical: float
) -> np.ndarray:
    """The move sizes, in `typical` moves, of the rolling `horizon`-session windows inside
    [first, entry) that both sides can price."""
    lo = max(first, 0)
    if entry - lo < horizon:
        return np.empty(0)
    starts, ends = slice(lo, entry - horizon + 1), slice(lo + horizon - 1, entry)
    with np.errstate(divide="ignore", invalid="ignore"):
        excess = (stock.close[ends] / stock.open[starts]) - (benchmark.close[ends] / benchmark.open[starts])
    return move_multiple(excess[np.isfinite(excess)], typical)


def measure_case(
    grid: SessionGrid, stock: AlignedBars, benchmark: AlignedBars, entry: int, last_settled: int
) -> list[HorizonResult]:
    """The case entered at grid session `entry`, at every horizon. A horizon is due
    once its exit session is at or before `last_settled`; a due horizon with a missing
    bar is UNPRICED, one not yet due is NOT_MATURED."""
    first = entry - TYPICAL_SESSIONS
    daily = typical_daily_move(daily_excess_moves(stock, benchmark, first, entry))
    results = []
    for horizon in HORIZONS:
        exit_ = entry + horizon - 1
        if exit_ > last_settled or exit_ >= len(grid.days):
            results.append(HorizonResult(horizon, Status.NOT_MATURED))
            continue
        prices = (stock.open[entry], stock.close[exit_], benchmark.open[entry], benchmark.close[exit_])
        if not all(usable(float(p)) for p in prices):
            results.append(HorizonResult(horizon, Status.UNPRICED))
            continue
        window = slice(max(first - 1, 0), exit_ + 1)
        if unadjusted_split(stock, window):
            results.append(HorizonResult(horizon, Status.SUSPECTED_SPLIT))
            continue
        stock_open, stock_close, bench_open, bench_close = (float(p) for p in prices)
        stock_return = stock_close / stock_open - 1.0
        benchmark_return = bench_close / bench_open - 1.0
        excess = stock_return - benchmark_return
        typical = None if daily is None else horizon_move(daily, horizon)
        ordinary = (
            np.empty(0)
            if typical is None
            else _ordinary_multiples(stock, benchmark, first, entry, horizon, typical)
        )
        results.append(
            HorizonResult(
                horizon,
                Status.MEASURED,
                Measure(
                    entry_session=grid.days[entry],
                    exit_session=grid.days[exit_],
                    stock_return=stock_return,
                    benchmark_return=benchmark_return,
                    excess_return=excess,
                    typical_move=typical,
                    move_multiple=None if typical is None else move_multiple(excess, typical),
                    ordinary_share=float(np.mean(ordinary >= BIG_MOVE)) if ordinary.size else None,
                ),
                size_distribution(ordinary) if ordinary.size else None,
            )
        )
    return results


def rest_of_day_excess(first: float, last: float, benchmark_first: float, benchmark_last: float) -> float | None:
    """The stock's move from the `first` price to the `last`, less the benchmark's over the
    same readings; None when a price is not usable."""
    if not all(usable(price) for price in (first, last, benchmark_first, benchmark_last)):
        return None
    return (last / first - 1.0) - (benchmark_last / benchmark_first - 1.0)


class RestOfDaySummary(BaseModel):
    """What the rest of the day came to over the cases that have one."""

    model_config = ConfigDict(frozen=True)

    cases: int
    median_excess: float | None
    share_beating: float | None


def summarize_rest_of_day(excesses: Sequence[float]) -> RestOfDaySummary:
    return RestOfDaySummary(
        cases=len(excesses),
        median_excess=median(excesses) if excesses else None,
        share_beating=fmean(x > 0 for x in excesses) if excesses else None,
    )


class HorizonSummary(BaseModel):
    """What one horizon's results come to. Shares and medians are None when nothing backs them."""

    model_config = ConfigDict(frozen=True)

    outcomes: int
    unpriced: int
    split_excluded: int
    no_move_size: int
    # Over the Outcomes that have a move size.
    share_at_2x: float | None
    ordinary_share: float | None
    median_multiple: float | None
    # The spreads of the move sizes behind the two shares.
    case_sizes: tuple[float, ...] | None
    ordinary_sizes: tuple[float, ...] | None
    # Over every Outcome: direction needs no move size.
    median_excess: float | None


def summarize(results: Sequence[HorizonResult]) -> HorizonSummary:
    """Summarise one horizon's results (one per case)."""
    measures = [r.measure for r in results if r.measure is not None]
    multiples = [m.move_multiple for m in measures if m.move_multiple is not None]
    # The sized cases whose stock has ordinary windows to be held against.
    compared = [
        (r.measure.ordinary_share, r.ordinary_sizes)
        for r in results
        if r.measure is not None
        and r.measure.move_multiple is not None
        and r.measure.ordinary_share is not None
        and r.ordinary_sizes is not None
    ]
    return HorizonSummary(
        outcomes=len(measures),
        unpriced=sum(r.status is Status.UNPRICED for r in results),
        split_excluded=sum(r.status is Status.SUSPECTED_SPLIT for r in results),
        no_move_size=len(measures) - len(multiples),
        share_at_2x=fmean(x >= BIG_MOVE for x in multiples) if multiples else None,
        ordinary_share=fmean(share for share, _ in compared) if compared else None,
        median_multiple=median(multiples) if multiples else None,
        case_sizes=size_distribution(np.array(multiples)) if multiples else None,
        ordinary_sizes=(
            tuple(np.mean([sizes for _, sizes in compared], axis=0).tolist()) if compared else None
        ),
        median_excess=median(m.excess_return for m in measures) if measures else None,
    )
