"""The graphs of a Popularity Alert and a Report, on one date axis, drawn for Discord's dark
theme and a phone's width.

An Alert's graph puts daily mentions as bars above the closing price as a line. It shades the
usual range of mentions, marks the latest value and holds the price axis to a minimum span. A
Report's puts daily candles, hollow when up and solid when down, with their 20-day average above
daily volume and daily mentions. Neither draws a price through a suspected split.

Drawing blocks, so callers run it off the event loop. matplotlib is not safe to use from
two threads at once, hence the lock.
"""

import io
import threading
from datetime import date

from matplotlib.axes import Axes
from matplotlib.dates import DateFormatter, MonthLocator, date2num
from matplotlib.figure import Figure
from matplotlib.patches import Rectangle
from matplotlib.ticker import FuncFormatter, MaxNLocator

from rs_analysis.popularity import ChartData, MentionDay, MentionsGraph
from rs_analysis.report import Candle, CandleGraph
from rs_bot.layout import dollars

_SURFACE = "#2b2d31"  # Discord's dark embed
_INK = "#f2f3f5"
_MUTED = "#a5a8ae"
_GRID = "#44464d"
_BARS = "#3987e5"
_LINE = "#d95926"
_AVERAGE = "#e0a526"

# Inches and dots: a phone shows the image about a third this wide, so the type is large.
_SIZE = (6.0, 5.4)
_REPORT_SIZE = (6.0, 7.4)  # three panels
_DPI = 200
_TEXT = 14
# The least the graph's price axis spans, as a fraction of the price, so a small move looks small.
MIN_PRICE_SPAN = 0.2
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
    polled = [(entry.day, entry.mentions) for entry in graph.days if entry.mentions is not None]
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
    """A dot on the latest value, labelled just above it, or above `above` where something
    taller beside it would be covered."""
    x = date2num(day)
    panel.plot([x], [value], linestyle="none", marker="o", markersize=7, color=_INK, zorder=3)
    panel.annotate(
        label, (x, value if above is None else above), xytext=(2, 7), textcoords="offset points", ha="right", va="bottom",
        color=_INK, fontsize=_TEXT - 1, fontweight="bold", bbox=_BACKING, zorder=4,
    )


def _latest_price(panel: Axes, data: ChartData) -> None:
    """Marks the latest close and holds the axis to at least its minimum span."""
    closes = data.priced
    if not closes:
        return
    _price_span(panel, min(close for _, close in closes), max(close for _, close in closes))
    day, close = closes[-1]
    _mark_latest(panel, day, close, f"{dollars(close)} on {day:%b} {day.day}")


def _price_span(panel: Axes, low: float, high: float) -> None:
    """Holds the price axis to at least its minimum span, so a small move looks small."""
    middle = (low + high) / 2
    span = max((high - low) * 1.6, middle * MIN_PRICE_SPAN)
    panel.set_ylim(middle - span / 2, middle + span / 2)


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


def _mentions_panel(panel: Axes, days: tuple[MentionDay, ...], symbol: str | None = None) -> None:
    unpolled = [entry.day for entry in days if entry.mentions is None]
    title = "Mentions per day" if symbol is None else f"{symbol} mentions per day"
    _style(panel, title + (" (hatched: no data)" if unpolled else ""))
    polled = [(entry.day, entry.mentions) for entry in days if entry.mentions is not None]
    panel.bar([date2num(day) for day, _ in polled], [count for _, count in polled], width=0.8, color=_BARS)
    for day in unpolled:
        x = date2num(day)
        # No edge line: neighbouring days read as one hatched stretch.
        panel.axvspan(x - 0.5, x + 0.5, facecolor="none", edgecolor=_MUTED, hatch="////", linewidth=0)
    top = max(max((count for _, count in polled), default=0), 1)
    panel.set_ylim(0, top * 1.3)  # room for the mark on the latest
    panel.yaxis.set_major_locator(MaxNLocator(nbins=4, integer=True))
    panel.yaxis.set_major_formatter(FuncFormatter(lambda value, _: f"{value:,.0f}"))


def _candle_panel(panel: Axes, symbol: str, graph: CandleGraph) -> None:
    _style(panel, f"{symbol} daily price")
    candles = [candle for _, candle in graph.candles if candle is not None]
    if graph.suspected_split:
        _no_line(panel, "No price candles: the stored prices\nhold a suspected split")
        return
    if not candles:
        _no_line(panel, "No daily bars stored")
        return
    low, high = min(candle.low for candle in candles), max(candle.high for candle in candles)
    _price_span(panel, low, high)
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
    _mark_latest(panel, latest.day, latest.close, label, above=high)
    panel.yaxis.set_major_locator(MaxNLocator(nbins=5))
    panel.yaxis.set_major_formatter(FuncFormatter(lambda value, _: f"${value:,.10g}"))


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
    candles = [candle for _, candle in graph.candles if candle is not None]
    if not candles:
        _no_line(panel, "No daily volume stored")
        return
    panel.bar([date2num(c.day) for c in candles], [c.volume for c in candles], width=0.8, color=_MUTED)
    panel.set_ylim(0, max(max(c.volume for c in candles), 1) * 1.3)
    latest = candles[-1]
    top = max(c.volume for c in candles)
    _mark_latest(panel, latest.day, latest.volume, _volume_label(latest.volume), above=top)
    panel.yaxis.set_major_locator(MaxNLocator(nbins=4))
    panel.yaxis.set_major_formatter(FuncFormatter(lambda value, _: _volume_label(value)))


def _volume_label(volume: float) -> str:
    for unit, size in (("B", 1e9), ("M", 1e6), ("K", 1e3)):
        if volume >= size:
            return f"{volume / size:.3g}{unit}"
    return f"{volume:,.0f}"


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
