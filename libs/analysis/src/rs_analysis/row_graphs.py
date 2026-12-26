"""What the graphs inside a post's rows draw, pure and deterministic: a stock's mentions and
price over the last days, and its change over three months beside the benchmark's.

A missed poll, reading or bar is None, never zero.
"""

from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from datetime import date, datetime, timedelta

from rs_analysis.outcomes import holds_split
from rs_analysis.popularity import chart_start
from rs_analysis.volume_graph import GraphSession, graph_session, split_shown
from rs_domain import (
    POPULARITY_POLL_MINUTES,
    IntradayReading,
    StoredDailyBar,
    TradingCalendar,
    eastern_day,
    eastern_day_start,
)

# Calendar days the graph of mentions and price covers, the as-of time's the last of them.
RECENT_DAYS = 5
_POLL = timedelta(minutes=POPULARITY_POLL_MINUTES)


@dataclass(frozen=True)
class RecentGraph:
    """Mentions every 30 minutes above price every 15, over the last days."""

    days: tuple[date, ...]  # Eastern days, the as-of time's last
    # Each poll boundary up to the as-of time: the stock's mentions, 0 when the poll left it
    # out, None when the poll is missed.
    mentions: tuple[tuple[datetime, int | None], ...]
    # The sessions of those days that had opened, whose marks are the market hours.
    sessions: tuple[GraphSession, ...]
    no_readings: bool
    # The readings or the daily bars hold what looks like a split, so no price line is drawn.
    suspected_split: bool


def recent_start(as_of: datetime) -> datetime:
    return eastern_day_start(eastern_day(as_of) - timedelta(days=RECENT_DAYS - 1))


def recent_graph(
    as_of: datetime,
    polls: Mapping[datetime, int],
    listed: Mapping[datetime, tuple[int, int]],
    readings: Sequence[IntradayReading],
    stock: Sequence[StoredDailyBar],
    calendar: TradingCalendar,
) -> RecentGraph:
    """The graph ending at `as_of`. `polls` holds the stored poll boundaries and `listed` the
    stock's (rank, mentions) at those that listed it, as a Baseline window reads them."""
    last = eastern_day(as_of)
    days = tuple(last - timedelta(days=back) for back in range(RECENT_DAYS - 1, -1, -1))
    mentions: list[tuple[datetime, int | None]] = []
    at = recent_start(as_of)
    while at <= as_of:
        if at in polls:
            mentions.append((at, listed[at][1] if at in listed else 0))
        # The latest poll may still be running.
        elif at + _POLL <= as_of:
            mentions.append((at, None))
        at += _POLL
    shown = [reading for reading in readings if reading.polled_at <= as_of]
    sessions = tuple(
        graph_session(day, shown, calendar, as_of)
        for day in calendar.sessions_in_range(days[0], last)
        if calendar.session_open(day) <= as_of
    )
    split = bool(shown and sessions) and split_shown(shown, stock, calendar, sessions[0].day, last)
    return RecentGraph(days, tuple(mentions), sessions, not shown, split)


@dataclass(frozen=True)
class ChangeGraph:
    """A stock's change over three months beside the benchmark's, from one session's closes."""

    first: date  # the first day of the three months
    last: date
    since: date | None  # the session both changes are from, None with no close of the stock
    stock: tuple[tuple[date, float | None], ...]
    benchmark: tuple[tuple[date, float | None], ...] | None  # None for the benchmark itself
    # The stored closes hold what looks like a split, so no line is drawn.
    suspected_split: bool


def change_graph(
    last: date,
    stock: Sequence[StoredDailyBar],
    benchmark: Sequence[StoredDailyBar],
    *,
    is_benchmark: bool,
) -> ChangeGraph:
    """The graph ending on `last`. The benchmark's bars also say which sessions there were."""
    first = chart_start(last)
    window = sorted((bar for bar in stock if first <= bar.session_date <= last), key=lambda bar: bar.session_date)
    own = {bar.session_date: bar.close for bar in window}
    against = {bar.session_date: bar.close for bar in benchmark if first <= bar.session_date <= last}
    sessions = sorted(own.keys() | against.keys())
    # From a session both closed, so that the two start level.
    since = next((day for day in sorted(own) if day in against), min(own, default=None))

    def changes(closes: Mapping[date, float]) -> tuple[tuple[date, float | None], ...]:
        base = None if since is None else closes.get(since)
        # Sessions before `since` are a gap, as is one without a close.
        return tuple(
            (day, closes[day] / base - 1 if since and base is not None and day >= since and day in closes else None)
            for day in sessions
        )

    return ChangeGraph(
        first,
        last,
        since,
        changes(own),
        None if is_benchmark else changes(against),
        holds_split(window),
    )
