"""A Report's Popularity maths, pure and deterministic: a stock's normal, and the days
and closes its chart draws.

Normal is the Baseline that ranks Alerts, turned back into a mention count and a rank.
The chart has one entry per calendar day, so that a day nobody polled is told apart from
a day the stock was not discussed.
"""

from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from datetime import date, datetime, timedelta

from rs_analysis.popularity_score import baseline, readings_over
from rs_analysis.surges import Surge
from rs_domain import StoredDailyBar

# Calendar days the chart covers, the last of them included: three months.
CHART_DAYS = 92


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
    """What a chart draws: every day of its range, the closing price of every session
    in it, None where the stock has no bar for that session, and the past surges in it."""

    days: tuple[MentionDay, ...]
    closes: tuple[tuple[date, float | None], ...]
    surges: tuple[Surge, ...] = ()


def chart_start(last: date) -> date:
    return last - timedelta(days=CHART_DAYS - 1)


def chart_data(
    last: date,
    highs: Mapping[date, int],
    stock: Sequence[StoredDailyBar],
    benchmark: Sequence[StoredDailyBar],
    surges: Sequence[Surge] = (),
) -> ChartData:
    """The chart ending on `last`. `highs` holds the stock's highest mention reading on
    each day that had any poll. The benchmark's bars say which sessions there were."""
    first = chart_start(last)
    days = tuple(
        MentionDay(day, highs.get(day))
        for day in (first + timedelta(days=n) for n in range(CHART_DAYS))
    )
    closes = {bar.session_date: bar.close for bar in stock}
    sessions = sorted({bar.session_date for bar in (*stock, *benchmark)})
    return ChartData(
        days,
        tuple((day, closes.get(day)) for day in sessions if first <= day <= last),
        tuple(surge for surge in surges if first <= surge.day <= last),
    )
