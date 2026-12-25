"""Popularity maths, pure and deterministic: a stock's normal, the usual range of its daily
mentions, and the days and closes a graph of them draws.

Normal is the Baseline that ranks Alerts, turned back into a mention count and a rank.
A graph has one entry per calendar day, so that a day nobody polled is told apart from
a day the stock was not discussed.
"""

from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from datetime import date, datetime, timedelta

import numpy as np

from rs_analysis.outcomes import SessionGrid, align, unadjusted_split
from rs_analysis.popularity_score import BASELINE_DAYS, baseline, readings_over
from rs_domain import StoredDailyBar

# Calendar days the chart covers, the last of them included: three months.
CHART_DAYS = 92
# Calendar days before the day shown whose mentions make the usual range.
USUAL_DAYS = 90
# Fewer polled days than the Baseline's two weeks say too little about what is usual.
MIN_USUAL_DAYS = BASELINE_DAYS


@dataclass(frozen=True)
class Normal:
    mentions: int
    rank: int


def normal_popularity(
    bottoms: Mapping[datetime, int], present: Mapping[datetime, tuple[int, int]]
) -> Normal | None:
    """A stock's normal over a Baseline window (see `readings_over`), or None when the
    window has too few polls to say."""
    found = baseline(readings_over(bottoms, present))
    if found is None:
        return None
    return Normal(mentions=round(found.normal_mentions), rank=round(found.normal_rank))


@dataclass(frozen=True)
class MentionDay:
    day: date
    # The day's highest reading, 0 when every poll left the stock out, None with no poll.
    mentions: int | None


@dataclass(frozen=True)
class ChartData:
    """What a graph of mentions and closes draws: every day of its range and the closing
    price of every session in it, None where the stock has no bar for that session."""

    days: tuple[MentionDay, ...]
    closes: tuple[tuple[date, float | None], ...]

    @property
    def polled(self) -> list[tuple[date, int]]:
        """The days that had a poll, with their mentions."""
        return polled_days(self.days)

    @property
    def priced(self) -> list[tuple[date, float]]:
        """The sessions that have a closing price."""
        return [(day, close) for day, close in self.closes if close is not None]


def chart_start(last: date) -> date:
    return last - timedelta(days=CHART_DAYS - 1)


def polled_days(days: Sequence[MentionDay]) -> list[tuple[date, int]]:
    """The days that had a poll, with their mentions."""
    return [(entry.day, entry.mentions) for entry in days if entry.mentions is not None]


def mention_days(last: date, highs: Mapping[date, int]) -> tuple[MentionDay, ...]:
    """Every day of the graph ending on `last`, from `highs`, each polled day's highest reading."""
    first = chart_start(last)
    return tuple(MentionDay(day, highs.get(day)) for day in (first + timedelta(days=n) for n in range(CHART_DAYS)))


def holds_suspected_split(bars: Sequence[StoredDailyBar]) -> bool:
    """Whether the stored prices of `bars`, one stock's in session order, hold what looks like
    a split. Their own sessions are read, so a jump across a session with no bar is still seen."""
    grid = SessionGrid(tuple(bar.session_date for bar in bars))
    return unadjusted_split(align(grid, bars), slice(None))


def chart_data(
    last: date,
    highs: Mapping[date, int],
    stock: Sequence[StoredDailyBar],
    benchmark: Sequence[StoredDailyBar],
) -> ChartData:
    """The chart ending on `last`. `highs` holds the stock's highest mention reading on
    each day that had any poll. The benchmark's bars say which sessions there were."""
    first = chart_start(last)
    closes = {bar.session_date: bar.close for bar in stock}
    sessions = sorted({bar.session_date for bar in (*stock, *benchmark)})
    return ChartData(
        mention_days(last, highs),
        tuple((day, closes.get(day)) for day in sessions if first <= day <= last),
    )


@dataclass(frozen=True)
class UsualRange:
    """The middle 80% of a stock's daily mentions."""

    low: float
    high: float


def usual_range(highs: Mapping[date, int], day: date) -> UsualRange | None:
    """The usual range over the USUAL_DAYS before `day`, whose own mentions never widen it.
    `highs` holds each polled day's highest reading; None with too few polled days."""
    first = day - timedelta(days=USUAL_DAYS)
    values = [mentions for polled, mentions in highs.items() if first <= polled < day]
    if len(values) < MIN_USUAL_DAYS:
        return None
    low, high = np.percentile(values, [10, 90])
    return UsualRange(float(low), float(high))


@dataclass(frozen=True)
class MentionsGraph:
    """What a Popularity Alert's main graph draws."""

    data: ChartData
    usual: UsualRange | None
    # The stored closes hold what looks like a split, so no line is drawn through them.
    suspected_split: bool


def mentions_graph(
    day: date,
    highs: Mapping[date, int],
    stock: Sequence[StoredDailyBar],
    benchmark: Sequence[StoredDailyBar],
) -> MentionsGraph:
    """The graph ending on `day`, from the same history as `chart_data`."""
    data = chart_data(day, highs, stock, benchmark)
    first = data.days[0].day
    window = sorted((bar for bar in stock if first <= bar.session_date <= day), key=lambda bar: bar.session_date)
    return MentionsGraph(data, usual_range(highs, day), holds_suspected_split(window))
