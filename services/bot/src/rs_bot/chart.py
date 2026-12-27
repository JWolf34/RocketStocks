"""The images of Reports and Alerts, drawn for Discord's dark theme and a phone's width.

A Popularity Alert's graph puts daily mentions as bars above the closing price as a line. It
shades the usual range of mentions, marks the latest value and holds the price axis to a minimum
span. A Report's puts daily candles, hollow when up and solid when down, with their 20-day
average above daily volume and daily mentions. Neither draws a price through a suspected split.

A Track record's is the spread of the move sizes after its past cases, as bars, against the
same stocks' on ordinary days, as a line over them.

A Volume surge Alert has two: the last sessions in 15-minute steps (price above shares
traded, a typical day dashed), and today's shares so far against the usual full day and past
surges, above the stock's and SPY's change. Their times are New York's.

A row's graphs: mentions above price over five days with market hours shaded, the change
over three months beside SPY's, the contracts traded by strike (calls above the line, puts
below), and past hits of Popularity surge: mentions around each, above its return against SPY.

Drawing blocks, so callers run it off the event loop. matplotlib is not safe to use from
two threads at once, hence the lock.
"""

import io
import math
import textwrap
import threading
from collections.abc import Sequence
from datetime import date, datetime, timedelta

from matplotlib.axes import Axes
from matplotlib.dates import DateFormatter, MonthLocator, date2num
from matplotlib.figure import Figure
from matplotlib.patches import Rectangle
from matplotlib.ticker import FuncFormatter, MaxNLocator

from rs_analysis.options import StrikesGraph
from rs_analysis.outcomes import BIG_BIN, BIG_MOVE, HORIZONS, SIZE_BIN, big_share
from rs_analysis.past_hits import AROUND_DAYS, NoMove, SurgeCase
from rs_analysis.popularity import ChartData, MentionDay, MentionsGraph, polled_days
from rs_analysis.price import Gap, Missing
from rs_analysis.report import Candle, CandleGraph
from rs_analysis.row_graphs import ChangeGraph, RecentGraph
from rs_analysis.volume_graph import GraphSession, SessionsGraph, TodayGraph
from rs_bot.layout import VOLUME_COLOUR, dollars, short_shares
from rs_domain import BENCHMARK, EASTERN, eastern_day_start

_SURFACE = "#2b2d31"  # Discord's dark embed
_INK = "#f2f3f5"
_MUTED = "#a5a8ae"
_GRID = "#44464d"
_BARS = "#3987e5"
_LINE = "#d95926"
_AVERAGE = "#e0a526"
_VOLUME = f"#{VOLUME_COLOUR:06x}"
_PAST = "#8e919c"

# Inches and dots: a phone shows the image about a third this wide, so the type is large.
_SIZE = (6.0, 5.4)
_REPORT_SIZE = (6.0, 7.4)  # three panels
_CHANGE_SIZE = (6.0, 3.8)  # one panel
_SIZES_SIZE = (6.0, 4.6)  # one panel
_DPI = 200
_TEXT = 14
# The least the graph's price axis spans, as a fraction of the price, so a small move looks small.
MIN_PRICE_SPAN = 0.2
# The same over a few sessions, which move far less than three months.
MIN_INTRADAY_SPAN = 0.05
# The least the price change today spans either side of zero.
MIN_CHANGE = 0.01
# Days of a five-day graph that the label of its latest value reaches back over.
_BESIDE = 0.4
# Behind a label drawn over data, so it stays readable.
_BACKING = {"facecolor": _SURFACE, "edgecolor": "none", "alpha": 0.85, "pad": 1.5}

_lock = threading.Lock()


def draw_candle_graph(symbol: str, graph: CandleGraph) -> bytes:
    """A Report's main graph as a PNG."""
    with _lock:
        return _png(candle_figure(symbol, graph))


def draw_mentions_graph(symbol: str, graph: MentionsGraph) -> bytes:
    """A Popularity Alert's main graph as a PNG."""
    with _lock:
        return _png(mentions_figure(symbol, graph))


def draw_sizes_graph(
    cases: tuple[float, ...], ordinary: tuple[float, ...], count: int, horizon: int, measured: date
) -> bytes:
    """The graph of a Track record row as a PNG."""
    with _lock:
        return _png(sizes_figure(cases, ordinary, count, horizon, measured))


def sizes_figure(
    cases: tuple[float, ...], ordinary: tuple[float, ...], count: int, horizon: int, measured: date
) -> Figure:
    """One step of the x axis for each bin of move size, the last open ended. `count` is the
    past cases behind `cases`."""
    figure = Figure(figsize=_SIZES_SIZE, facecolor=_SURFACE, layout="constrained")
    panel = figure.subplots()
    _style(panel, f"Size of the {horizon}-day move, as of {measured:%b} {measured.day}")
    bins = len(cases)
    panel.bar(range(bins), cases, width=0.8, color=_BARS, label=f"after {count:,} past cases")
    edges = [n - 0.5 for n in range(bins + 1)]
    panel.stairs(ordinary, edges, color=_INK, linewidth=2, label="ordinary days")
    panel.axvline(edges[BIG_BIN], color=_MUTED, linewidth=1.2, linestyle="--")
    panel.text(
        0.98, 0.96, f"{BIG_MOVE:g}x or more\ncases {big_share(cases):.0%}\nordinary {big_share(ordinary):.0%}",
        transform=panel.transAxes, ha="right", va="top", color=_INK, fontsize=_TEXT - 1, fontweight="bold",
        bbox=_BACKING, zorder=4,
    )
    panel.set_ylim(0, max(*cases, *ordinary) * 1.45)  # room for the shares above the bars
    panel.set_xlim(edges[0], edges[-1])
    whole = round(1 / SIZE_BIN)  # bins to a typical move
    ticks = range(0, bins, whole)
    panel.set_xticks(
        [edges[n] for n in ticks], [f"{n * SIZE_BIN:g}x{'+' if n == bins - 1 else ''}" for n in ticks]
    )
    panel.set_xlabel("times the stock's typical move", color=_MUTED, fontsize=_TEXT - 2)
    panel.yaxis.set_major_locator(MaxNLocator(nbins=4))
    panel.yaxis.set_major_formatter(FuncFormatter(lambda value, _: f"{value:.0%}"))
    _legend(figure)
    return figure


def _png(figure: Figure) -> bytes:
    image = io.BytesIO()
    figure.savefig(image, format="png", dpi=_DPI, facecolor=_SURFACE)
    return image.getvalue()


def candle_figure(symbol: str, graph: CandleGraph) -> Figure:
    figure = Figure(figsize=_REPORT_SIZE, facecolor=_SURFACE, layout="constrained")
    price, volume, mentions = figure.subplots(3, 1, sharex=True, height_ratios=(1.7, 1, 1))
    _candle_panel(price, symbol, graph)
    _volume_panel(volume, graph)
    _mentions_panel(mentions, graph.days)
    polled = polled_days(graph.days)
    if polled:
        day, count = polled[-1]
        _mark_latest(mentions, day, count, f"{count:,}")
    _date_axis(mentions, graph.days[0].day, graph.days[-1].day, after=1.5)
    return figure


def mentions_figure(symbol: str, graph: MentionsGraph) -> Figure:
    data = graph.data
    figure = Figure(figsize=_SIZE, facecolor=_SURFACE, layout="constrained")
    mentions, price = figure.subplots(2, 1, sharex=True)
    _mentions_panel(mentions, data.days, symbol)
    _usual_range(mentions, graph)
    if data.polled:
        day, count = data.polled[-1]
        _mark_latest(mentions, day, count, f"{count:,}")
    if graph.suspected_split:
        _style(price, "Closing price")
        _no_line(price, "No price line: the stored prices\nhold a suspected split")
    else:
        _price_panel(price, data)
        _latest_price(price, data)
    if graph.usual is not None:
        _legend(figure)
    _date_axis(price, data.days[0].day, data.days[-1].day, after=1.5)  # room for the mark on the last day
    return figure


def _legend(figure: Figure) -> None:
    figure.legend(
        loc="outside lower center", ncols=2, frameon=False, labelcolor=_INK, fontsize=_TEXT - 3,
        handletextpad=0.2, columnspacing=1.0,
    )


def _date_axis(panel: Axes, first: date, last: date, *, after: float = 0.5) -> None:
    """The dates under the panels, reaching `after` days past the last one."""
    panel.set_xlim(date2num(first) - 0.5, date2num(last) + after)
    panel.xaxis.set_major_locator(MonthLocator())
    panel.xaxis.set_major_formatter(DateFormatter("%b %-d"))


def _usual_range(panel: Axes, graph: MentionsGraph) -> None:
    usual = graph.usual
    if usual is None:
        panel.text(
            0.01, 0.96, "No usual range: too little history", transform=panel.transAxes,
            ha="left", va="top", color=_INK, fontsize=_TEXT - 3, bbox=_BACKING, zorder=4,
        )
        return
    # Over the bars, so it reads across them; the edges keep a range of no width in sight.
    panel.axhspan(usual.low, usual.high, color=_INK, alpha=0.2, label="usual range", zorder=2)
    for level in (usual.low, usual.high):
        panel.axhline(level, color=_MUTED, linewidth=1, linestyle="--", zorder=2)
    panel.set_ylim(0, max(panel.get_ylim()[1], usual.high * 1.22))


def _mark_latest(panel: Axes, day: date, value: float, label: str, *, above: float | None = None) -> None:
    _mark(panel, date2num(day), value, label, above=above)


def _mark(
    panel: Axes, x: float, value: float, label: str, *, above: float | None = None, after: bool = False
) -> None:
    """A dot on a value, labelled just above it, or above `above` where something taller beside
    it would be covered. `after` puts the label to the right of its point, for one near the
    left edge."""
    panel.plot([x], [value], linestyle="none", marker="o", markersize=7, color=_INK, zorder=3)
    panel.annotate(
        label, (x, value if above is None else above), xytext=(-2 if after else 2, 7), textcoords="offset points",
        ha="left" if after else "right", va="bottom",
        color=_INK, fontsize=_TEXT - 1, fontweight="bold", bbox=_BACKING, zorder=4,
    )


def _hold_span(panel: Axes, prices: list[float], fraction: float) -> None:
    """Holds the price axis to at least `fraction` of the price, never reaching below zero."""
    low, high = min(prices), max(prices)
    middle = (low + high) / 2
    span = max((high - low) * 1.6, middle * fraction)
    panel.set_ylim(max(middle - span / 2, 0), middle + span / 2)


def _mark_end(panel: Axes, points: Sequence[tuple[float, float]], label: str) -> None:
    """Marks the last of (x, value) points of a five-day graph, the label above what stands
    beside it, so that it covers none of the line."""
    x, value = points[-1]
    _mark(panel, x, value, label, above=max(beside for at, beside in points if at > x - _BESIDE))


def _dollar_axis(panel: Axes, *, nbins: int = 4) -> None:
    panel.yaxis.set_major_locator(MaxNLocator(nbins=nbins))
    panel.yaxis.set_major_formatter(FuncFormatter(lambda value, _: f"${value:,.10g}"))


def _latest_price(panel: Axes, data: ChartData) -> None:
    """Marks the latest close and holds the axis to at least its minimum span."""
    closes = data.priced
    if not closes:
        return
    _hold_span(panel, [close for _, close in closes], MIN_PRICE_SPAN)
    day, close = closes[-1]
    _mark_latest(panel, day, close, f"{dollars(close)} on {day:%b} {day.day}")


def _no_line(panel: Axes, why: str) -> None:
    panel.set_yticks([])
    panel.text(
        0.5, 0.5, why, transform=panel.transAxes, ha="center", va="center", color=_MUTED, fontsize=_TEXT,
    )


def _note(panel: Axes, x: float, y: float, text: str, *, size: int = _TEXT - 3) -> None:
    """Words in a corner of a panel: (x, y) as shares of it, anchored on the side they are near."""
    panel.text(
        x, y, text, transform=panel.transAxes, ha="left" if x < 0.5 else "right",
        va="bottom" if y < 0.5 else "top", color=_INK, fontsize=size, bbox=_BACKING, zorder=4,
    )


def _percent_axis(panel: Axes, drawn: list[float], room: float, *, least: float = MIN_CHANGE) -> None:
    """A y axis of changes, level either side of zero and `room` times the largest drawn."""
    reach = max(least, *(abs(value) * room for value in drawn))
    panel.set_ylim(-reach, reach)
    panel.axhline(0, color=_MUTED, linewidth=1)
    panel.yaxis.set_major_locator(MaxNLocator(nbins=4, symmetric=True))
    panel.yaxis.set_major_formatter(FuncFormatter(lambda value, _: f"{value * 100:+.10g}%" if value else "0%"))


def _style(panel: Axes, title: str) -> None:
    panel.set_facecolor(_SURFACE)
    panel.set_title(title, loc="left", color=_INK, fontsize=_TEXT)
    panel.tick_params(colors=_MUTED, labelsize=_TEXT - 2, length=0)
    panel.grid(axis="y", color=_GRID, linewidth=0.8)
    panel.set_axisbelow(True)
    for side, spine in panel.spines.items():
        spine.set_visible(side == "bottom")
        spine.set_color(_GRID)


def _mentions_panel(panel: Axes, days: tuple[MentionDay, ...], symbol: str | None = None) -> None:
    unpolled = [entry.day for entry in days if entry.mentions is None]
    title = "Mentions per day" if symbol is None else f"{symbol} mentions per day"
    _style(panel, title + (" (hatched: no data)" if unpolled else ""))
    polled = polled_days(days)
    panel.bar([date2num(day) for day, _ in polled], [count for _, count in polled], width=0.8, color=_BARS)
    for day in unpolled:
        _hatch(panel, date2num(day), 0.5)
    _count_axis(panel, [count for _, count in polled])


def _hatch(panel: Axes, x: float, half: float) -> None:
    """Marks the stretch of `half` either side of `x` as having no data."""
    # No edge line: neighbouring stretches read as one.
    panel.axvspan(x - half, x + half, facecolor="none", edgecolor=_MUTED, hatch="////", linewidth=0)


def _count_axis(panel: Axes, counts: list[int]) -> None:
    """A y axis of whole numbers from zero, with room for the mark on the latest."""
    panel.set_ylim(0, max([1, *counts]) * 1.3)
    panel.yaxis.set_major_locator(MaxNLocator(nbins=4, integer=True))
    panel.yaxis.set_major_formatter(FuncFormatter(lambda value, _: f"{value:,.0f}"))


def _candle_panel(panel: Axes, symbol: str, graph: CandleGraph) -> None:
    _style(panel, f"{symbol} daily price")
    candles = graph.bars
    if graph.suspected_split:
        _no_line(panel, "No price candles: the stored prices\nhold a suspected split")
        return
    if not candles:
        _no_line(panel, "No daily bars stored")
        return
    low, high = min(candle.low for candle in candles), max(candle.high for candle in candles)
    # The average reaches back before the graph, so it can lie outside the candles.
    averages = [value for _, value in graph.average if value is not None]
    _hold_span(panel, [low, high, *averages], MIN_PRICE_SPAN)
    bottom, top = panel.get_ylim()
    for candle in candles:
        _draw_candle(panel, candle, (top - bottom) / 500)
    if any(value is not None for _, value in graph.average):
        # NaN breaks the line where there is no average.
        panel.plot(
            [date2num(day) for day, _ in graph.average],
            [float("nan") if value is None else value for _, value in graph.average],
            color=_AVERAGE, linewidth=1.6, label="20-day average",
        )
        panel.legend(loc="upper left", frameon=False, labelcolor=_INK, fontsize=_TEXT - 3)
    latest = candles[-1]
    label = f"{dollars(latest.close)} on {latest.day:%b} {latest.day.day}"
    _mark_latest(panel, latest.day, latest.close, label, above=max([high, *averages]))
    _dollar_axis(panel, nbins=5)


def _draw_candle(panel: Axes, candle: Candle, least: float) -> None:
    """One session: its range as a wick and open to close as a body, hollow when up. A body
    is at least `least` tall, so a day that closed where it opened still shows."""
    x = date2num(candle.day)
    low, high = sorted((candle.open, candle.close))
    # The wick stops at the body, so a hollow one stays hollow.
    panel.vlines([x, x], [candle.low, high], [low, candle.high], color=_INK, linewidth=0.9)
    panel.add_patch(
        Rectangle(
            (x - 0.4, low), 0.8, max(high - low, least),
            facecolor="none" if candle.up else _INK, edgecolor=_INK, linewidth=0.9,
        )
    )


def _volume_panel(panel: Axes, graph: CandleGraph) -> None:
    _style(panel, "Daily volume")
    candles = graph.bars
    if not candles:
        _no_line(panel, "No daily volume stored")
        return
    panel.bar([date2num(c.day) for c in candles], [c.volume for c in candles], width=0.8, color=_MUTED)
    panel.set_ylim(0, max(max(c.volume for c in candles), 1) * 1.3)
    latest = candles[-1]
    top = max(c.volume for c in candles)
    _mark_latest(panel, latest.day, latest.volume, short_shares(latest.volume), above=top)
    panel.yaxis.set_major_locator(MaxNLocator(nbins=4))
    panel.yaxis.set_major_formatter(FuncFormatter(lambda value, _: short_shares(value)))


def _price_panel(panel: Axes, data: ChartData) -> None:
    _style(panel, "Closing price")
    if not data.priced:
        _no_line(panel, "No closing prices stored")
        return
    days = [date2num(day) for day, _ in data.closes]
    # NaN breaks the line at a session without a bar.
    closes = [float("nan") if close is None else close for _, close in data.closes]
    panel.plot(days, closes, color=_LINE, linewidth=2, marker="o", markersize=2.5)
    _dollar_axis(panel)


def draw_sessions_graph(symbol: str, graph: SessionsGraph) -> bytes:
    """A Volume surge Alert's main graph as a PNG."""
    with _lock:
        return _png(sessions_figure(symbol, graph))


def draw_today_graph(symbol: str, graph: TodayGraph) -> bytes:
    """The graph of a Volume surge Alert's Activity row as a PNG."""
    with _lock:
        return _png(today_figure(symbol, graph))


def _number(value: float | None) -> float:
    return math.nan if value is None else value  # NaN breaks a line and draws no bar


def sessions_figure(symbol: str, graph: SessionsGraph) -> Figure:
    """One step of the x axis for each mark, a step apart between sessions, so a half day
    is narrower than a full one."""
    figure = Figure(figsize=_SIZE, facecolor=_SURFACE, layout="constrained")
    price, shares = figure.subplots(2, 1, sharex=True, height_ratios=(2, 3))
    _style(price, f"{symbol} price every 15 minutes")
    missing = any(step.traded is None for session in graph.sessions for step in session.steps[: session.due])
    _style(shares, "Shares per 15 minutes" + (" (hatched: no data)" if missing else ""))

    start, middles = 0, []
    points: list[tuple[int, float]] = []  # (x, price) of each step with a reading
    latest_shares: tuple[int, int] | None = None
    for number, session in enumerate(graph.sessions):
        today = number == len(graph.sessions) - 1
        at = [start + n for n in range(len(session.steps))]
        if number:
            for panel in (price, shares):
                panel.axvline(start - 1, color=_GRID, linewidth=1.2)
        if not graph.suspected_split:
            prices = [_number(step.price) for step in session.steps]
            price.plot(at, prices, color=_INK, linewidth=1.8, marker="o", markersize=1.5)
            points.extend((x, step.price) for x, step in zip(at, session.steps, strict=True) if step.price is not None)
        shares.bar(at, [_number(step.traded) for step in session.steps], width=0.8,
                   color=_VOLUME if today else _MUTED)
        if graph.no_typical is None:
            shares.plot(at, [_number(step.typical) for step in session.steps], color=_INK,
                        linewidth=1.2, linestyle="--", label="typical day", zorder=3)
        for x, step in zip(at[: session.due], session.steps, strict=False):
            if step.traded is None:
                _hatch(shares, x, 0.5)
            elif today:
                latest_shares = (x, step.traded)
        middles.append(start + (len(session.steps) - 1) / 2)
        start += len(session.steps) + 1

    price.set_xlim(-1, start - 1)
    price.set_xticks(middles, [f"{session.day:%a} {session.day.day}" for session in graph.sessions])
    if graph.suspected_split:
        _no_line(price, "No price line: the stored data\nholds a suspected split")
    elif points:
        _hold_span(price, [value for _, value in points], MIN_INTRADAY_SPAN)
        _dollar_axis(price, nbins=3)
        _mark(price, *points[-1], dollars(points[-1][1]))
    shares.set_ylim(0, shares.get_ylim()[1] * 1.2)
    shares.yaxis.set_major_locator(MaxNLocator(nbins=3))
    shares.yaxis.set_major_formatter(FuncFormatter(lambda value, _: _axis_shares(value)))
    if latest_shares is not None:
        _mark(shares, *latest_shares, short_shares(latest_shares[1]))
    note = "typical day dashed" if graph.no_typical is None else f"No typical day: {_why_none(graph.no_typical)}"
    shares.text(0.01, 0.96, note, transform=shares.transAxes, ha="left", va="top", color=_INK,
                fontsize=_TEXT - 3, bbox=_BACKING, zorder=4)
    return figure


def _why_none(gap: Gap) -> str:
    """Why the daily bars give no normal."""
    return "suspected split" if gap.why is Missing.SUSPECTED_SPLIT else "too little history"


def _minutes(session: GraphSession, moment: datetime) -> float:
    """Minutes from the session's open, the x axis of the graph of one day."""
    return (moment - session.opens).total_seconds() / 60


def _so_far(session: GraphSession) -> tuple[list[float], list[float]]:
    """(minutes, shares so far) from nothing at the open, NaN where a reading gives none."""
    x = [0.0, *(_minutes(session, step.mark) for step in session.steps)]
    return x, [0.0, *(_number(step.total) for step in session.steps)]


def today_figure(symbol: str, graph: TodayGraph) -> Figure:
    today = graph.today
    figure = Figure(figsize=_SIZE, facecolor=_SURFACE, layout="constrained")
    shares, change = figure.subplots(2, 1, sharex=True, height_ratios=(3, 2))
    _style(shares, f"Shares so far, {today.day:%a %b} {today.day.day}")
    _style(change, "Price change today (New York time)")

    at, totals = _so_far(today)
    usual = graph.usual
    if isinstance(usual, Gap):
        note = f"No usual range: {_why_none(usual)}"
    else:
        share = [0.0, *(step.share for step in today.steps)]
        shares.fill_between(at, [usual.low * s for s in share], [usual.high * s for s in share],
                            color=_INK, alpha=0.2, linewidth=0, label="usual range")
        note = "shaded: usual range"
    for surge in graph.surges:
        shares.plot(*_so_far(surge), color=_PAST, linewidth=1.5)
    if graph.surges:
        days = " and ".join(f"{surge.day:%b} {surge.day.day}" for surge in graph.surges)
        note += f"\ngrey: past hit{'s' if len(graph.surges) > 1 else ''}, {days}"
    x, totals = at[: today.due + 1], totals[: today.due + 1]
    shares.plot(x, totals, color=_VOLUME, linewidth=3, marker="o", markersize=3)
    shares.set_ylim(0, shares.get_ylim()[1] * 1.45)  # room for the note above the lines
    shares.yaxis.set_major_locator(MaxNLocator(nbins=4))
    shares.yaxis.set_major_formatter(FuncFormatter(lambda value, _: _axis_shares(value)))
    latest = next(((mx, total) for mx, total in zip(reversed(x), reversed(totals), strict=True)
                   if not math.isnan(total)), None)
    if latest is not None and latest[0] > 0:
        moment = today.opens + timedelta(minutes=latest[0])
        _mark(shares, *latest, f"{short_shares(latest[1])} by {_clock(moment)}", after=latest[0] < at[-1] / 2)
    shares.text(0.01, 0.98, note, transform=shares.transAxes, ha="left", va="top", color=_INK,
                fontsize=_TEXT - 3, bbox=_BACKING, zorder=4)

    _changes(change, symbol, today, graph.benchmark)
    end = max([at[-1], *(_minutes(surge, surge.steps[-1].mark) for surge in graph.surges)])
    change.set_xlim(0, end + 8)
    ticks = [minute for minute in (0, 90, 210) if minute < end - 60] + [end]
    change.set_xticks(ticks, [_clock(today.opens + timedelta(minutes=minute)) for minute in ticks])
    return figure


def _changes(panel: Axes, symbol: str, today: GraphSession, benchmark: GraphSession) -> None:
    lines = []
    for name, session, colour in ((BENCHMARK, benchmark, _PAST), (symbol, today, _INK)):
        x = [_minutes(session, step.mark) for step in session.steps[: session.due]]
        lines.append((name, colour, x, [_number(step.change) for step in session.steps[: session.due]]))
    drawn = _change_lines(panel, lines, MIN_CHANGE)
    if not drawn:
        _no_line(panel, "No price change: no previous close")
    elif symbol not in drawn:
        panel.text(0.01, 0.96, f"{symbol}: no previous close", transform=panel.transAxes, ha="left",
                   va="top", color=_INK, fontsize=_TEXT - 3, bbox=_BACKING)


def _change_lines(
    panel: Axes, lines: Sequence[tuple[str, str, list[float], list[float]]], least: float
) -> set[str]:
    """Draws each (name, colour, x, change) line around zero, its end labelled, on an axis
    reaching at least `least` either side. Returns the names that had anything to draw."""
    ends: list[tuple[str, str, float, float]] = []
    drawn: list[float] = []
    for name, colour, x, values in lines:
        panel.plot(x, values, color=colour, linewidth=2, marker="o", markersize=2)
        known = [(at, value) for at, value in zip(x, values, strict=True) if not math.isnan(value)]
        if known:
            ends.append((name, colour, *known[-1]))
            drawn.extend(value for _, value in known)
    if not ends:
        return set()
    _percent_axis(panel, drawn, 1.4, least=least)
    panel.set_ylim(bottom=max(panel.get_ylim()[0], -1.0))  # a price cannot fall further than all of it
    # The higher of the two is labelled above its line's end and the other below.
    for place, (name, colour, at, value) in enumerate(sorted(ends, key=lambda end: end[-1])):
        above = place == len(ends) - 1
        panel.annotate(
            f"{name} {value:+.1%}", (at, value), xytext=(6, 6 if above else -6), textcoords="offset points",
            ha="left", va="bottom" if above else "top", color=colour, fontsize=_TEXT - 2,
            fontweight="bold", bbox=_BACKING, zorder=4,
        )
    return {name for name, *_ in ends}


def draw_recent_graph(symbol: str, graph: RecentGraph) -> bytes:
    """The mentions and price of the last days as a PNG."""
    with _lock:
        return _png(recent_figure(symbol, graph))


def recent_figure(symbol: str, graph: RecentGraph) -> Figure:
    figure = Figure(figsize=_SIZE, facecolor=_SURFACE, layout="constrained")
    mentions, price = figure.subplots(2, 1, sharex=True)
    missed = [at for at, count in graph.mentions if count is None]
    _style(mentions, f"{symbol} mentions every 30 min" + (" (hatched: no data)" if missed else ""))
    _style(price, "Price every 15 min (shaded: market hours)")

    mentions.plot(
        [date2num(at) for at, _ in graph.mentions], [_number(count) for _, count in graph.mentions],
        color=_BARS, linewidth=2, marker="o", markersize=1.5,
    )
    for at in missed:
        _hatch(mentions, date2num(at), 1 / 96)  # a quarter of an hour, in days
    polled = [(date2num(at), count) for at, count in graph.mentions if count is not None]
    _count_axis(mentions, [count for _, count in polled])
    if polled:
        _mark_end(mentions, polled, f"{polled[-1][1]:,}")

    for session in graph.sessions:
        if not session.due:
            continue
        # To the close, or to the latest mark of a session under way.
        end = session.steps[session.due - 1].mark
        for panel in (mentions, price):
            panel.axvspan(date2num(session.opens), date2num(end), color=_INK, alpha=0.1, linewidth=0, zorder=0)

    if graph.no_readings:
        _no_line(price, "No price line: no 15-minute\nreadings are stored")
    elif graph.suspected_split:
        _no_line(price, "No price line: the stored data\nholds a suspected split")
    else:
        points: list[tuple[float, float]] = []
        # A line for each session: the closed hours between them are not a gap.
        for session in graph.sessions:
            steps = session.steps[: session.due]
            marks = [date2num(step.mark) for step in steps]
            price.plot(marks, [_number(step.price) for step in steps], color=_INK, linewidth=1.8,
                       marker="o", markersize=1.5)
            points.extend((x, step.price) for x, step in zip(marks, steps, strict=True) if step.price is not None)
        if points:
            _hold_span(price, [value for _, value in points], MIN_INTRADAY_SPAN)
            _dollar_axis(price)
            _mark_end(price, points, dollars(points[-1][1]))

    starts = [date2num(eastern_day_start(day)) for day in graph.days]
    for start in starts[1:]:
        for panel in (mentions, price):
            panel.axvline(start, color=_GRID, linewidth=1)
    price.set_xlim(starts[0], starts[-1] + 1)
    price.set_xticks([start + 0.5 for start in starts], [f"{day:%a} {day.day}" for day in graph.days])
    return figure


def draw_change_graph(symbol: str, graph: ChangeGraph) -> bytes:
    """The change over three months as a PNG."""
    with _lock:
        return _png(change_figure(symbol, graph))


def change_figure(symbol: str, graph: ChangeGraph) -> Figure:
    figure = Figure(figsize=_CHANGE_SIZE, facecolor=_SURFACE, layout="constrained")
    panel = figure.subplots()
    since = graph.since
    _style(panel, "Change over three months" if since is None else f"Change since {since:%b} {since.day}")
    _date_axis(panel, graph.first, graph.last, after=24)  # room for the labels at the lines' ends
    if graph.suspected_split:
        _no_line(panel, "No price line: the stored prices\nhold a suspected split")
        return figure
    if since is None:
        _no_line(panel, "No daily bars stored")
        return figure
    def line(
        name: str, colour: str, changes: tuple[tuple[date, float | None], ...]
    ) -> tuple[str, str, list[float], list[float]]:
        return name, colour, [date2num(day) for day, _ in changes], [_number(value) for _, value in changes]

    lines = [] if graph.benchmark is None else [line(BENCHMARK, _PAST, graph.benchmark)]
    lines.append(line(symbol, _INK, graph.stock))
    drawn = _change_lines(panel, lines, MIN_PRICE_SPAN / 2)
    note = None
    if graph.benchmark is None:
        note = f"{BENCHMARK} is the benchmark: nothing to compare with"
    elif BENCHMARK not in drawn:
        note = f"No {BENCHMARK} bars to compare with"
    if note is not None:
        panel.text(0.01, 0.96, note, transform=panel.transAxes, ha="left", va="top", color=_INK,
                   fontsize=_TEXT - 3, bbox=_BACKING, zorder=4)
    return figure


def _axis_shares(value: float) -> str:
    return short_shares(value).replace(".0", "")


def _clock(moment: datetime) -> str:
    return f"{moment.astimezone(EASTERN):%I:%M}".lstrip("0")


def draw_strikes_graph(symbol: str, session: date, graph: StrikesGraph) -> bytes:
    """The graph of a Report's Options row as a PNG."""
    with _lock:
        return _png(strikes_figure(symbol, session, graph))


def draw_surges_graph(symbol: str, cases: tuple[SurgeCase, ...], as_of: date) -> bytes:
    """The graph of a Report's Past hits row as a PNG."""
    with _lock:
        return _png(surges_figure(symbol, cases, as_of))


def strikes_figure(symbol: str, session: date, graph: StrikesGraph) -> Figure:
    figure = Figure(figsize=_SIZE, facecolor=_SURFACE, layout="constrained")
    panel = figure.subplots()
    _style(panel, f"{symbol} contracts by strike, {session:%a %b} {session.day}")
    strikes = [s.strike for s in graph.strikes]
    shown = [*strikes, *([] if graph.price is None else [graph.price])]
    reach = max(shown) - min(shown) or max(shown) * 0.1
    gap = min((high - low for low, high in zip(strikes, strikes[1:], strict=False)), default=reach / 10)
    # Never so thin that a phone loses it.
    width = max(gap * 0.8, min(reach / 120, gap))
    panel.bar(strikes, [s.calls for s in graph.strikes], width=width, color=_BARS)
    panel.bar(strikes, [-s.puts for s in graph.strikes], width=width, color=_LINE)
    top = max(max(s.calls, s.puts) for s in graph.strikes) * 1.6  # room for the words
    panel.set_ylim(-top, top)
    panel.set_xlim(min(shown) - reach * 0.05 - width, max(shown) + reach * 0.05 + width)
    panel.axhline(0, color=_MUTED, linewidth=1)
    panel.yaxis.set_major_locator(MaxNLocator(nbins=6, symmetric=True, integer=True))
    panel.yaxis.set_major_formatter(FuncFormatter(lambda value, _: _axis_shares(abs(value))))
    panel.xaxis.set_major_locator(MaxNLocator(nbins=5))
    panel.xaxis.set_major_formatter(FuncFormatter(lambda value, _: f"${value:,.10g}"))
    _note(panel, 0.01, 0.98, "Calls (up)", size=_TEXT - 2)
    below = "Puts (down)"
    if graph.outside:
        below += f"\n{graph.outside:,} at other strikes not shown"
    _note(panel, 0.01, 0.02, below, size=_TEXT - 2)
    if graph.price is None:
        _note(panel, 0.99, 0.98, "No stock price in the chain")
    else:
        panel.axvline(graph.price, color=_INK, linewidth=1.5, linestyle="--", zorder=3)
        # Beside the line, on the side with more room.
        right = graph.price <= sum(panel.get_xlim()) / 2
        panel.annotate(
            f"price {dollars(graph.price)}", (graph.price, 0.9), xycoords=("data", "axes fraction"),
            xytext=(4 if right else -4, 0), textcoords="offset points", ha="left" if right else "right",
            color=_INK, fontsize=_TEXT - 1, fontweight="bold", bbox=_BACKING, zorder=4,
        )
    return figure


# One for each past hit, newest first, so that none is told apart by colour alone.
_SURGES = ((_INK, "o"), (_BARS, "s"), (_LINE, "^"), (_AVERAGE, "D"), (_PAST, "v"))


def surge_day(day: date, as_of: date) -> str:
    year = "" if day.year == as_of.year else f" {day.year}"
    return f"{day:%b} {day.day}{year}"


def surges_figure(symbol: str, cases: tuple[SurgeCase, ...], as_of: date) -> Figure:
    """`cases` are newest first, at most as many as there are markers."""
    figure = Figure(figsize=_REPORT_SIZE, facecolor=_SURFACE, layout="constrained")
    mentions, after = figure.subplots(2, 1)
    _style(mentions, f"{symbol} Popularity surges only")
    _style(after, f"Return vs {BENCHMARK} after each")
    offsets = range(-AROUND_DAYS, AROUND_DAYS + 1)
    horizons = range(len(HORIZONS))
    for case, (colour, marker) in zip(cases, _SURGES[: len(cases)], strict=True):
        style = {"color": colour, "marker": marker, "markersize": 5, "linewidth": 1.8}
        label = surge_day(case.hit.day, as_of)
        mentions.plot(offsets, [_number(value) for value in case.multiples], label=label, **style)
        moves = [math.nan if isinstance(move, NoMove) else move for move in case.hit.moves]
        after.plot(horizons, moves, **style)
    _surge_mentions_axes(mentions, cases, as_of)
    _surge_moves_axes(after, cases, as_of)
    _legend(figure)
    return figure


def _surge_mentions_axes(panel: Axes, cases: tuple[SurgeCase, ...], as_of: date) -> None:
    panel.set_xlim(-AROUND_DAYS - 0.5, AROUND_DAYS + 0.5)
    panel.set_xticks([-AROUND_DAYS, 0, AROUND_DAYS], [f"-{AROUND_DAYS} days", "surge", f"+{AROUND_DAYS} days"])
    panel.axvline(0, color=_GRID, linewidth=1.2, zorder=1)
    notes = ["mentions per day, x normal"]
    # A normal not known and one of no mentions both leave no multiple, for reasons of their own.
    for why, normal in (("no normal", None), ("not normally discussed", 0)):
        days = [surge_day(case.hit.day, as_of) for case in cases if case.normal == normal]
        if days:
            notes.append(textwrap.fill(f"{why}: {', '.join(days)}", width=44))
    drawn = [value for case in cases for value in case.multiples if value is not None]
    if not drawn:
        _no_line(panel, "\n".join(["No multiple to draw", *notes[1:]]))
        return
    panel.set_ylim(0, max(*drawn, 1) * 1.45)  # room for the notes above the lines
    panel.yaxis.set_major_locator(MaxNLocator(nbins=4))
    panel.yaxis.set_major_formatter(FuncFormatter(lambda value, _: f"{value:,.10g}x"))
    panel.axhline(1, color=_MUTED, linewidth=1, linestyle="--")
    _note(panel, 0.01, 0.98, "\n".join(notes))
    for case in cases:  # the newest with a value on its surge's day
        value = case.multiples[AROUND_DAYS]
        if value is not None:
            _mark(panel, 0, value, f"{value:.1f}x {surge_day(case.hit.day, as_of)}", after=True)
            return


def _surge_moves_axes(panel: Axes, cases: tuple[SurgeCase, ...], as_of: date) -> None:
    panel.set_xlim(-0.4, len(HORIZONS) - 0.6)
    panel.set_xticks(range(len(HORIZONS)), [f"{horizon}d" for horizon in HORIZONS])
    drawn = [move for case in cases for move in case.hit.moves if not isinstance(move, NoMove)]
    if not drawn:
        _no_line(panel, "No return yet due and measurable")
        return
    _percent_axis(panel, drawn, 1.6)
    if len(drawn) < len(cases) * len(HORIZONS):
        _note(panel, 0.01, 0.98, "due or n/a: not drawn")
    for case in cases:  # the newest with a return, at its latest horizon
        known = [(x, move) for x, move in enumerate(case.hit.moves) if not isinstance(move, NoMove)]
        if known:
            x, move = known[-1]
            _mark(panel, x, move, f"{move:+.1%} {surge_day(case.hit.day, as_of)}", after=x == 0)
            return
