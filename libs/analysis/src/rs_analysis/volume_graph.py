"""What a Volume surge Alert draws and says of a stock's shares, pure and deterministic: its
usual full day, whether today is already a three-month high, and the 15-minute steps of
the last sessions.

Shares in a step are the difference of two readings' `judged_volume`, so a backfilled
reading counts with its scale factor. A step missing either reading is None, never zero.
"""

from collections.abc import Collection, Sequence
from dataclasses import dataclass
from datetime import date, datetime

from rs_analysis.intraday import (
    VOLUME_CURVE,
    basis_gap,
    price_today,
    session_elapsed,
    share_traded,
)
from rs_analysis.outcomes import holds_split
from rs_analysis.popularity import UsualRange, chart_start, middle_80
from rs_analysis.price import Gap, Missing, normal_volume_before, volumes_before
from rs_domain import (
    IntradayReading,
    StoredDailyBar,
    TradingCalendar,
    eastern_day,
    previous_session,
    session_marks,
)

# The sessions the main graph covers, the Alert's own the last of them.
GRAPH_SESSIONS = 5


def usual_volume(
    stock: Sequence[StoredDailyBar], benchmark: Sequence[StoredDailyBar], day: date
) -> UsualRange | Gap:
    """The middle 80% of the daily volumes `day`'s normal is the median of."""
    earlier = volumes_before(stock, benchmark, [day])[day]
    return earlier if isinstance(earlier, Gap) else middle_80(earlier)


def volume_three_month_high(volume: int, stock: Sequence[StoredDailyBar], day: date) -> bool:
    """Whether `volume`, traded so far on `day`, is at least every full day of the three months
    before it. A history shorter than that, or holding a suspected split, cannot say."""
    first = chart_start(day)
    earlier = sorted((bar for bar in stock if bar.session_date < day), key=lambda bar: bar.session_date)
    if not earlier or earlier[0].session_date > first:
        return False
    window = [bar for bar in earlier if bar.session_date >= first]
    if not window or holds_split(window):
        return False
    return volume >= max(bar.volume for bar in window)


@dataclass(frozen=True)
class Step:
    """The 15 minutes of a session ending at `mark`. `price` and `total` (the shares so far)
    are the reading's, None without one; `traded` is what traded in the step, and `typical`
    what a typical day trades in it."""

    mark: datetime
    price: float | None
    change: float | None  # from the previous close the reading carries
    total: int | None
    traded: int | None
    typical: float | None
    share: float  # of a day's shares usually traded by the mark


@dataclass(frozen=True)
class GraphSession:
    day: date
    opens: datetime
    steps: tuple[Step, ...]  # one for every mark of the session, half days included
    # The marks up to the as-of time: a later one is not missing, it is not yet.
    due: int


def graph_session(
    day: date,
    readings: Sequence[IntradayReading],
    calendar: TradingCalendar,
    as_of: datetime,
    *,
    normal: float | None = None,
) -> GraphSession:
    """`day`'s session from `readings` up to `as_of`. `normal` is the stock's normal full-day
    volume, None with none."""
    opens, closes = calendar.session_open(day), calendar.session_close(day)
    by_mark = {r.polled_at: r for r in readings if r.polled_at <= as_of}
    steps: list[Step] = []
    before: int | None = 0  # nothing has traded before the first step
    shared = 0.0
    for mark in session_marks(calendar, day):
        reading = by_mark.get(mark)
        total = None if reading is None else reading.judged_volume
        share = share_traded(VOLUME_CURVE, session_elapsed(mark, opens, closes))
        # A total below the one before it (a backfilled reading beside a live one) says
        # nothing about the step.
        traded = None if total is None or before is None or total < before else total - before
        change = None if reading is None else price_today(reading, None, is_benchmark=True).change
        steps.append(
            Step(
                mark=mark,
                price=None if reading is None else reading.price,
                change=None if isinstance(change, Gap) else change,
                total=total,
                traded=traded,
                typical=None if normal is None else normal * (share - shared),
                share=share,
            )
        )
        before, shared = total, share
    return GraphSession(day, opens, tuple(steps), sum(step.mark <= as_of for step in steps))


def graph_days(calendar: TradingCalendar, day: date) -> tuple[date, ...]:
    """The sessions the main graph covers, ending with `day`."""
    days = [day]
    while len(days) < GRAPH_SESSIONS:
        days.append(previous_session(calendar, days[-1]))
    return tuple(reversed(days))


@dataclass(frozen=True)
class SessionsGraph:
    """What a Volume surge Alert's main graph draws."""

    sessions: tuple[GraphSession, ...]
    # Why there is no typical day, None when there is one.
    no_typical: Gap | None
    # The readings or the daily bars hold what looks like a split, so no price line is drawn.
    suspected_split: bool


def sessions_graph(
    days: Sequence[date],
    readings: Collection[IntradayReading],
    stock: Sequence[StoredDailyBar],
    benchmark: Sequence[StoredDailyBar],
    calendar: TradingCalendar,
    as_of: datetime,
) -> SessionsGraph | None:
    """The graph of `days`, oldest first and the last of them `as_of`'s, from the first that
    has a reading; None when none has. Every session is held against the last one's typical
    day."""
    shown = [r for r in readings if r.polled_at <= as_of]
    if not shown:
        return None
    first = min(eastern_day(r.polled_at) for r in shown)
    normal = normal_volume_before(stock, benchmark, days[-1])
    sessions = tuple(
        graph_session(day, shown, calendar, as_of, normal=None if isinstance(normal, Gap) else normal)
        for day in days
        if day >= first
    )
    return SessionsGraph(
        sessions,
        normal if isinstance(normal, Gap) else None,
        split_shown(shown, stock, calendar, sessions[0].day, days[-1]),
    )


def split_shown(
    readings: Sequence[IntradayReading],
    stock: Sequence[StoredDailyBar],
    calendar: TradingCalendar,
    first: date,
    last: date,
) -> bool:
    """Whether what `readings` and the daily bars from `first` to `last` count may be on
    different bases: what looks like a split is among them."""
    bars = sorted((bar for bar in stock if bar.session_date < last), key=lambda bar: bar.session_date)
    since = previous_session(calendar, first)
    if holds_split([bar for bar in bars if bar.session_date >= since]):
        return True
    closes = {bar.session_date: bar.close for bar in bars}
    for reading in readings:
        day = eastern_day(reading.polled_at)
        latest = next((bar.close for bar in reversed(bars) if bar.session_date < day), None)
        if basis_gap(reading, closes.get(previous_session(calendar, day)), latest) is Missing.SUSPECTED_SPLIT:
            return True
    return False


@dataclass(frozen=True)
class TodayGraph:
    """What the graph of a Volume surge Alert's Activity row draws."""

    today: GraphSession
    benchmark: GraphSession
    usual: UsualRange | Gap
    # Past surges, oldest first.
    surges: tuple[GraphSession, ...]
