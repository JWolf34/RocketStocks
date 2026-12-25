"""The maths behind a Report, pure and deterministic: which measures are far from the stock's
normal, and the days, candles and 20-day average its main graph draws.
"""

from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from datetime import date, timedelta

from rs_analysis.outcomes import SessionGrid, align, unadjusted_split
from rs_analysis.popularity import MentionDay, chart_data
from rs_domain import StoredDailyBar

# A measure at this multiple of its normal, or more, is named in a Report's conclusion.
FAR_FROM_NORMAL = 2.0
# Sessions whose closes the graph's average is over.
AVERAGE_SESSIONS = 20
# Calendar days of bars before the graph's first that hold those sessions, with room to spare.
AVERAGE_LEAD = timedelta(days=45)


@dataclass(frozen=True)
class Measures:
    far: tuple[str, ...]  # at FAR_FROM_NORMAL times normal or more
    unjudged: tuple[str, ...]  # with no multiple to judge by


def far_from_normal(multiples: Mapping[str, float | None]) -> Measures:
    """Which measures are far from normal. `multiples` holds each one's multiple of its normal,
    None where it cannot be told and infinity where its normal is nothing at all."""
    return Measures(
        far=tuple(name for name, multiple in multiples.items() if multiple is not None and multiple >= FAR_FROM_NORMAL),
        unjudged=tuple(name for name, multiple in multiples.items() if multiple is None),
    )


@dataclass(frozen=True)
class Candle:
    day: date
    open: float
    high: float
    low: float
    close: float
    volume: int

    @property
    def up(self) -> bool:
        """It closed at or above its open."""
        return self.close >= self.open


@dataclass(frozen=True)
class CandleGraph:
    """What a Report's main graph draws."""

    days: tuple[MentionDay, ...]  # every calendar day of the graph
    # Each session of the graph, None where the stock has no bar for it.
    candles: tuple[tuple[date, Candle | None], ...]
    # The mean close of the 20 sessions ending on each, None where one of them has no bar.
    average: tuple[tuple[date, float | None], ...]
    # The stored prices hold what looks like a split, so no price is drawn through them.
    suspected_split: bool


def candle_graph(
    last: date,
    highs: Mapping[date, int],
    stock: Sequence[StoredDailyBar],
    benchmark: Sequence[StoredDailyBar],
) -> CandleGraph:
    """The graph ending on `last`. `highs` holds each polled day's highest mention reading;
    the bars reach back AVERAGE_LEAD before the graph, and the benchmark's say which
    sessions there were."""
    days = chart_data(last, highs, (), ()).days
    first = days[0].day
    bars = {bar.session_date: bar for bar in stock if bar.session_date <= last}
    sessions = sorted({bar.session_date for bar in (*stock, *benchmark) if bar.session_date <= last})
    candles: list[tuple[date, Candle | None]] = []
    average: list[tuple[date, float | None]] = []
    for index, day in enumerate(sessions):
        if day < first:
            continue
        bar = bars.get(day)
        candles.append(
            (day, None if bar is None else Candle(day, bar.open, bar.high, bar.low, bar.close, bar.volume))
        )
        window = [bars.get(earlier) for earlier in sessions[max(index - AVERAGE_SESSIONS + 1, 0) : index + 1]]
        closes = [found.close for found in window if found is not None]
        average.append((day, sum(closes) / len(closes) if len(closes) == AVERAGE_SESSIONS else None))
    # The stock's own sessions, so a jump across a session with no bar is still seen. The
    # average reaches back before the graph, so a split there withholds the price too.
    shown = [day for day in sessions if day >= first]
    reach = sessions[max(len(sessions) - len(shown) - AVERAGE_SESSIONS + 1, 0) :]
    window_bars = [bars[day] for day in reach if day in bars]
    grid = SessionGrid(tuple(bar.session_date for bar in window_bars))
    split = unadjusted_split(align(grid, window_bars), slice(None))
    return CandleGraph(days, tuple(candles), tuple(average), split)
