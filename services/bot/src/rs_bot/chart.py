"""A Report's chart: daily mentions as bars above, the closing price as a line below, on
one date axis, drawn for Discord's dark theme and a phone's width. Past hits of every
Trigger are marked above the bars, solid when posted as an Alert and hollow otherwise.

Drawing blocks, so callers run it off the event loop. matplotlib is not safe to use from
two threads at once, hence the lock.
"""

import io
import threading

from matplotlib.axes import Axes
from matplotlib.dates import DateFormatter, MonthLocator, date2num
from matplotlib.figure import Figure
from matplotlib.ticker import FuncFormatter, MaxNLocator

from rs_analysis.popularity import ChartData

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

_lock = threading.Lock()


def draw_chart(symbol: str, data: ChartData) -> bytes:
    """The chart as a PNG."""
    with _lock:
        figure = chart_figure(symbol, data)
        image = io.BytesIO()
        figure.savefig(image, format="png", dpi=_DPI, facecolor=_SURFACE)
        return image.getvalue()


def chart_figure(symbol: str, data: ChartData) -> Figure:
    figure = Figure(figsize=_SIZE, facecolor=_SURFACE, layout="constrained")
    mentions, price = figure.subplots(2, 1, sharex=True)
    _mentions_panel(mentions, symbol, data)
    _price_panel(price, data)
    if data.hits:
        figure.legend(
            loc="outside lower center", ncols=2, frameon=False, labelcolor=_INK, fontsize=_TEXT - 3,
            handletextpad=0.2, columnspacing=1.0,
        )

    first, last = data.days[0].day, data.days[-1].day
    price.set_xlim(date2num(first) - 0.5, date2num(last) + 0.5)
    price.xaxis.set_major_locator(MonthLocator())
    price.xaxis.set_major_formatter(DateFormatter("%b %-d"))
    return figure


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
    polled = [(entry.day, entry.mentions) for entry in data.days if entry.mentions is not None]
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
    if not any(close is not None for _, close in data.closes):
        panel.set_yticks([])
        panel.text(
            0.5, 0.5, "No closing prices stored", transform=panel.transAxes,
            ha="center", va="center", color=_MUTED, fontsize=_TEXT,
        )
        return
    days = [date2num(day) for day, _ in data.closes]
    # NaN breaks the line at a session without a bar.
    closes = [float("nan") if close is None else close for _, close in data.closes]
    panel.plot(days, closes, color=_LINE, linewidth=2, marker="o", markersize=2.5)
    panel.yaxis.set_major_locator(MaxNLocator(nbins=4))
    panel.yaxis.set_major_formatter(FuncFormatter(lambda value, _: f"${value:,.10g}"))
