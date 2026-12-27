"""A Report's price and volume maths: what a stock did lately, pure and deterministic.

SPY's stored sessions are the session calendar. Bars are aligned on the sessions the
stock or SPY has a bar for, so a bar only one of them is missing never shifts a horizon.

- An h-session move is close to close, ending at the stock's latest bar; against the
  benchmark it is the stock's return less the benchmark's over the same sessions.
- Its size in typical moves uses the Outcomes definition, measured on the sessions
  before the move began.
- Normal volume is the median of the NORMAL_VOLUME_SESSIONS before the latest one.

A number that cannot be computed is None and carries the Gap that says why.
"""

from bisect import bisect_left
from collections.abc import Collection, Sequence
from dataclasses import dataclass
from datetime import date, timedelta
from enum import StrEnum

import numpy as np

from rs_analysis.outcomes import (
    HORIZONS,
    MIN_TYPICAL_SESSIONS,
    TYPICAL_SESSIONS,
    AlignedBars,
    SessionGrid,
    align,
    daily_excess_moves,
    horizon_move,
    move_multiple,
    typical_daily_move,
    unadjusted_split,
    usable,
)
from rs_domain import StoredDailyBar

NORMAL_VOLUME_SESSIONS = 60
MIN_NORMAL_VOLUME_SESSIONS = 20
# Calendar days of bars before the latest one that hold every session a reading looks at,
# with room for weekends and holidays.
LOOKBACK = timedelta(days=2 * (TYPICAL_SESSIONS + max(HORIZONS)))


class Missing(StrEnum):
    # The stock's stored history does not reach back far enough.
    TOO_FEW_SESSIONS = "too_few_sessions"
    NO_BAR = "no_bar"
    NO_BENCHMARK_BAR = "no_benchmark_bar"
    SUSPECTED_SPLIT = "suspected_split"
    SHORT_MOVE_HISTORY = "short_move_history"
    SHORT_VOLUME_HISTORY = "short_volume_history"
    # The stock did not move against the benchmark, so it has no typical move.
    NO_DEVIATION = "no_deviation"
    # An intraday reading's own.
    NO_PREVIOUS_CLOSE = "no_previous_close"
    NO_BENCHMARK_READING = "no_benchmark_reading"
    NO_VOLUME_CURVE = "no_volume_curve"
    NO_SCALE_FACTOR = "no_scale_factor"


@dataclass(frozen=True)
class Gap:
    why: Missing
    # The session whose bar is missing, for NO_BAR and NO_BENCHMARK_BAR.
    day: date | None = None


@dataclass(frozen=True)
class Move:
    """One horizon. Each value is a number or the Gap that stands in for it; all three
    of the last are None for the benchmark itself, which has nothing to compare with."""

    horizon: int
    change: float | Gap
    excess: float | Gap | None = None
    multiple: float | Gap | None = None


@dataclass(frozen=True)
class PriceReading:
    session: date
    close: float
    # Benchmark sessions after `session`.
    sessions_behind: int
    is_benchmark: bool
    moves: tuple[Move, ...]


@dataclass(frozen=True)
class VolumeReading:
    session: date
    volume: int
    normal: float | Gap


def _align(
    stock: Sequence[StoredDailyBar], benchmark: Sequence[StoredDailyBar]
) -> tuple[SessionGrid, AlignedBars, AlignedBars, int]:
    """Both on one grid, and the index of the stock's latest bar."""
    grid = SessionGrid(tuple(sorted({bar.session_date for bar in (*stock, *benchmark)})))
    last = grid.days.index(max(bar.session_date for bar in stock))
    return grid, align(grid, stock), align(grid, benchmark), last


def typical_move_ending(stock: AlignedBars, benchmark: AlignedBars, end: int) -> float | Gap:
    """The typical daily move over the sessions before index `end` of their grid, or why
    there is none. The caller rules out a suspected split."""
    history = daily_excess_moves(stock, benchmark, end - TYPICAL_SESSIONS, end)
    daily = typical_daily_move(history)
    if daily is None:
        return Gap(Missing.SHORT_MOVE_HISTORY if history.size < MIN_TYPICAL_SESSIONS else Missing.NO_DEVIATION)
    return daily


def _move(
    grid: SessionGrid,
    stock: AlignedBars,
    benchmark: AlignedBars,
    last: int,
    horizon: int,
    *,
    is_benchmark: bool,
) -> Move:
    def missing(gap: Gap) -> Move:
        return Move(horizon, gap) if is_benchmark else Move(horizon, gap, gap, gap)

    start = last - horizon
    if start < 0 or not np.isfinite(stock.close[: start + 1]).any():
        return missing(Gap(Missing.TOO_FEW_SESSIONS))
    for index in (start, last):
        if not usable(float(stock.close[index])):
            return missing(Gap(Missing.NO_BAR, grid.days[index]))
    if unadjusted_split(stock, slice(start, last + 1)):
        return missing(Gap(Missing.SUSPECTED_SPLIT))
    change = float(stock.close[last] / stock.close[start]) - 1.0
    if is_benchmark:
        return Move(horizon, change)

    for index in (start, last):
        if not usable(float(benchmark.close[index])):
            gap = Gap(Missing.NO_BENCHMARK_BAR, grid.days[index])
            return Move(horizon, change, gap, gap)
    excess = change - (float(benchmark.close[last] / benchmark.close[start]) - 1.0)

    # The move's first session is the one after its starting close.
    first = start + 1 - TYPICAL_SESSIONS
    if unadjusted_split(stock, slice(max(first - 1, 0), last + 1)):
        return Move(horizon, change, excess, Gap(Missing.SUSPECTED_SPLIT))
    daily = typical_move_ending(stock, benchmark, start + 1)
    if isinstance(daily, Gap):
        return Move(horizon, change, excess, daily)
    return Move(horizon, change, excess, move_multiple(excess, horizon_move(daily, horizon)))


def price_reading(
    stock: Sequence[StoredDailyBar], benchmark: Sequence[StoredDailyBar], *, is_benchmark: bool = False
) -> PriceReading | None:
    """The stock's latest close and its moves against `benchmark`; None with no bars."""
    if not stock:
        return None
    grid, aligned, against, last = _align(stock, benchmark)
    session = grid.days[last]
    return PriceReading(
        session=session,
        close=float(aligned.close[last]),
        sessions_behind=sum(bar.session_date > session for bar in benchmark),
        is_benchmark=is_benchmark,
        moves=tuple(
            _move(grid, aligned, against, last, horizon, is_benchmark=is_benchmark) for horizon in HORIZONS
        ),
    )


def normal_volume(earlier: Sequence[int]) -> float | None:
    """The median of the sessions' volumes before the one being judged; None with too few."""
    recent = earlier[-NORMAL_VOLUME_SESSIONS:]
    return float(np.median(recent)) if len(recent) >= MIN_NORMAL_VOLUME_SESSIONS else None


def _volumes_before(
    by_day: dict[date, int], grid: SessionGrid, aligned: AlignedBars, end: int, split_end: int
) -> list[int] | Gap:
    """The volumes of the grid sessions before index `end` that a normal is made of; a
    suspected split among the bars before index `split_end` withholds them."""
    first = max(end - NORMAL_VOLUME_SESSIONS, 0)
    earlier = [by_day[day] for day in grid.days[first:end] if day in by_day]
    if len(earlier) < MIN_NORMAL_VOLUME_SESSIONS:
        return Gap(Missing.SHORT_VOLUME_HISTORY)
    if unadjusted_split(aligned, slice(first, split_end)):
        return Gap(Missing.SUSPECTED_SPLIT)
    return earlier


def volumes_before(
    stock: Sequence[StoredDailyBar], benchmark: Sequence[StoredDailyBar], days: Collection[date]
) -> dict[date, list[int] | Gap]:
    """For each of `days`, the stock's volumes of the sessions before it that its normal
    volume is the median of. The benchmark's bars only say which sessions there were."""
    if not stock:
        return {day: Gap(Missing.SHORT_VOLUME_HISTORY) for day in days}
    grid, aligned, _, _ = _align(stock, benchmark)
    by_day = {bar.session_date: bar.volume for bar in stock}
    ends = {day: bisect_left(grid.days, day) for day in days}
    return {day: _volumes_before(by_day, grid, aligned, end, end) for day, end in ends.items()}


def normal_volume_before(
    stock: Sequence[StoredDailyBar], benchmark: Sequence[StoredDailyBar], day: date
) -> float | Gap:
    """The stock's normal full-day volume for `day`, from the sessions before it. The
    benchmark's bars only say which sessions there were."""
    earlier = volumes_before(stock, benchmark, [day])[day]
    return earlier if isinstance(earlier, Gap) else float(np.median(earlier))


def volume_reading(
    stock: Sequence[StoredDailyBar], benchmark: Sequence[StoredDailyBar]
) -> VolumeReading | None:
    """The latest session's volume against its normal; None with no bars. The benchmark's
    bars only say which sessions there were."""
    if not stock:
        return None
    grid, aligned, _, last = _align(stock, benchmark)
    by_day = {bar.session_date: bar.volume for bar in stock}
    # A split at the latest bar itself also withholds the normal it is compared with.
    earlier = _volumes_before(by_day, grid, aligned, last, last + 1)
    normal = earlier if isinstance(earlier, Gap) else float(np.median(earlier))
    return VolumeReading(session=grid.days[last], volume=by_day[grid.days[last]], normal=normal)
