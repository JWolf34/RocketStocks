"""The images of a Report and a Popularity Alert: daily mentions as bars above, the closing
price as a line below, on one date axis, drawn for Discord's dark theme and a phone's width.

A Report's chart marks past hits of every Trigger above the bars, solid when posted as an
Alert and hollow otherwise. An Alert's graph shades the usual range of mentions, marks the
latest values, holds the price axis to a minimum span and draws no price through a
suspected split.

Drawing blocks, so callers run it off the event loop. matplotlib is not safe to use from
two threads at once, hence the lock.
"""

import io
import threading
from datetime import date

from matplotlib.axes import Axes
from matplotlib.dates import DateFormatter, MonthLocator, date2num
from matplotlib.figure import Figure
from matplotlib.ticker import FuncFormatter, MaxNLocator

from rs_analysis.popularity import ChartData, MentionsGraph
from rs_bot.layout import dollars

_SURFACE = "#2b2d31"  # Discord's dark embed
_INK = "#f2f3f5"
_MUTED = "#a5a8ae"
_GRID = "#44464d"
_BARS = "#3987e5"
_LINE = "#d95926"

# Inches and dots: a phone shows the image about a third this wide, so the type is large.
_SIZE = (6.0, 5.4)
_DPI = 200
_TEXT = 14
# The least the graph's price axis spans, as a fraction of the price, so a small move looks small.
MIN_PRICE_SPAN = 0.2
# Behind a label drawn over data, so it stays readable.
_BACKING = {"facecolor": _SURFACE, "edgecolor": "none", "alpha": 0.85, "pad": 1.5}

_lock = threading.Lock()


def draw_chart(symbol: str, data: ChartData) -> bytes:
    """The chart as a PNG."""
    with _lock:
        return _png(chart_figure(symbol, data))


def draw_mentions_graph(symbol: str, graph: MentionsGraph) -> bytes:
    """A Popularity Alert's main graph as a PNG."""
    with _lock:
        return _png(mentions_figure(symbol, graph))


def _png(figure: Figure) -> bytes:
    image = io.BytesIO()
    figure.savefig(image, format="png", dpi=_DPI, facecolor=_SURFACE)
    return image.getvalue()


def chart_figure(symbol: str, data: ChartData) -> Figure:
    figure = Figure(figsize=_SIZE, facecolor=_SURFACE, layout="constrained")
    mentions, price = figure.subplots(2, 1, sharex=True)
    _mentions_panel(mentions, symbol, data)
    _price_panel(price, data)
    if data.hits:
        _legend(figure)
    _date_axis(price, data)
    return figure


def mentions_figure(symbol: str, graph: MentionsGraph) -> Figure:
    data = graph.data
    figure = Figure(figsize=_SIZE, facecolor=_SURFACE, layout="constrained")
    mentions, price = figure.subplots(2, 1, sharex=True)
    _mentions_panel(mentions, symbol, data)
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
    _date_axis(price, data, after=1.5)  # room for the mark on the last day
    return figure


def _legend(figure: Figure) -> None:
    figure.legend(
        loc="outside lower center", ncols=2, frameon=False, labelcolor=_INK, fontsize=_TEXT - 3,
        handletextpad=0.2, columnspacing=1.0,
    )


def _date_axis(price: Axes, data: ChartData, *, after: float = 0.5) -> None:
    """The dates under both panels, reaching `after` days past the last one."""
    first, last = data.days[0].day, data.days[-1].day
    price.set_xlim(date2num(first) - 0.5, date2num(last) + after)
    price.xaxis.set_major_locator(MonthLocator())
    price.xaxis.set_major_formatter(DateFormatter("%b %-d"))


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


def _mark_latest(panel: Axes, day: date, value: float, label: str) -> None:
    x = date2num(day)
    panel.plot([x], [value], linestyle="none", marker="o", markersize=7, color=_INK, zorder=3)
    panel.annotate(
        label, (x, value), xytext=(2, 7), textcoords="offset points", ha="right", va="bottom",
        color=_INK, fontsize=_TEXT - 1, fontweight="bold", bbox=_BACKING, zorder=4,
    )


def _latest_price(panel: Axes, data: ChartData) -> None:
    """Marks the latest close and holds the axis to at least its minimum span."""
    closes = data.priced
    if not closes:
        return
    low, high = min(close for _, close in closes), max(close for _, close in closes)
    middle = (low + high) / 2
    span = max((high - low) * 1.6, middle * MIN_PRICE_SPAN)
    panel.set_ylim(middle - span / 2, middle + span / 2)
    day, close = closes[-1]
    _mark_latest(panel, day, close, f"{dollars(close)} on {day:%b} {day.day}")


def _no_line(panel: Axes, why: str) -> None:
    panel.set_yticks([])
    panel.text(
        0.5, 0.5, why, transform=panel.transAxes, ha="center", va="center", color=_MUTED, fontsize=_TEXT,
    )


def _style(panel: Axes, title: str) -> None:
    panel.set_facecolor(_SURFACE)
    panel.set_title(title, loc="left", color=_INK, fontsize=_TEXT)
    panel.tick_params(colors=_MUTED, labelsize=_TEXT - 2, length=0)
    panel.grid(axis="y", color=_GRID, linewidth=0.8)
    panel.set_axisbelow(True)
    for side, spine in panel.spines.items():
        spine.set_visible(side == "bottom")
        spine.set_color(_GRID)


def _mentions_panel(panel: Axes, symbol: str, data: ChartData) -> None:
    unpolled = [entry.day for entry in data.days if entry.mentions is None]
    _style(panel, f"{symbol} mentions per day" + (" (hatched: no data)" if unpolled else ""))
    polled = data.polled
    panel.bar([date2num(day) for day, _ in polled], [count for _, count in polled], width=0.8, color=_BARS)
    for day in unpolled:
        x = date2num(day)
        # No edge line: neighbouring days read as one hatched stretch.
        panel.axvspan(x - 0.5, x + 0.5, facecolor="none", edgecolor=_MUTED, hatch="////", linewidth=0)
    top = max(max((count for _, count in polled), default=0), 1)
    # A row of marks above the tallest bar.
    panel.set_ylim(0, top * (1.22 if data.hits else 1.08))
    for posted, label in ((True, "hit posted as an Alert"), (False, "hit without an Alert")):
        marked = [date2num(hit.day) for hit in data.hits if hit.posted is posted]
        if marked:
            panel.scatter(
                marked, [top * 1.12] * len(marked), marker="v", s=55, linewidths=1.2,
                facecolors=_INK if posted else "none", edgecolors=_INK, label=label,
            )
    panel.yaxis.set_major_locator(MaxNLocator(nbins=4, integer=True))
    panel.yaxis.set_major_formatter(FuncFormatter(lambda value, _: f"{value:,.0f}"))


def _price_panel(panel: Axes, data: ChartData) -> None:
    _style(panel, "Closing price")
    if not data.priced:
        _no_line(panel, "No closing prices stored")
        return
    days = [date2num(day) for day, _ in data.closes]
    # NaN breaks the line at a session without a bar.
    closes = [float("nan") if close is None else close for _, close in data.closes]
    panel.plot(days, closes, color=_LINE, linewidth=2, marker="o", markersize=2.5)
    panel.yaxis.set_major_locator(MaxNLocator(nbins=4))
    panel.yaxis.set_major_formatter(FuncFormatter(lambda value, _: f"${value:,.10g}"))
