"""Throwaway, read-only: how Schwab's volume sources differ, measured on a volume probe directory.

    python volume_sources.py DIR

Prints counts, shares and ratios only (no symbols, prices or volumes); progress goes to stderr.
Writes nothing. A figure is `median [p10 p25 p75 p90]`; n is the number of cases behind it.

Words used below, per stock-day:
  daily       the session's daily bar volume
  R           five-minute volume of regular hours
  RC          R plus the bar that starts at the close
  PRC         RC plus pre-market
  ALL         every five-minute bar returned, all extended hours
  by t        five-minute volume up to t, pre-market included, the running bar counted in proportion
  present     the curve as built today: by t / daily
  candidate   by t / the day's own five-minute total (one of R, RC, PRC, ALL)
A candidate assumes the five-minute bars are an incomplete sample of the day whose missing share
is the same all day, so that scaling them by daily / total restores what live quotes count. With
R and RC the total leaves pre-market out while "by t" counts it in, which is right only if the
daily bar leaves pre-market out too.

SPY is in no section. Stock-days with a bad five-minute bar or no daily bar are left out.

A  Assumes the session's daily bar holds the true day's volume and a quote counts it alike.
B  Live quote / (by t x daily / total), t being the quote's own time, "by t" from the bars fetched
   for that round, daily and total from the calls made after the session. 1 means the candidate
   accounts for the quote. It does not depend on how usual the day was. The winner is chosen on
   the stocks of $1M and over.
C  Coverage is total / daily over the history's stock-days, half days included. Daily bars of the
   history are the ones the probe sized the stocks with. Stocks with under 5 days have no
   within-stock or between-stock figure.
   By price band: a test of one explanation of the missing volume, that the bars leave out odd lots
   (trades under 100 shares), which would cost high-priced stocks more. A stock-day's band is that
   of its daily close. A stock-day is left out when that close and the last regular five-minute
   price are more than the backfill's limit apart (different split bases), or when it has no
   regular bar. A close adjusted for a later split is not the price that traded. Each stock counts
   once per band, with the median over its days there. The rank correlation (Spearman) is over the
   stocks of one size group, median coverage against median close. Bars carry no trade sizes, so
   this can support or weaken the explanation, not prove it.
D  Curves are the median over full-day stock-days, each day's share taken against its own total.
E  Live share (A) / the curve at the same share of the session elapsed. Curves come from the
   history, the truth from one session: a gap may be the curve or the day. The day-to-day table
   shows each session's median share over the usual (median) one, to size the second.
F  The volume multiple quote / (daily x curve). The session's own daily bar stands in for the
   normal, so a correct curve gives about 1. It is E's ratio pooled, with the share at 1.5x and
   over: how often a day of ordinary size would read half as large again.
G  The quote just after the close / daily, beside each curve at 1.0, which stops before the bar
   that starts at the close, and with that bar. The closing auction can land in it.
H  The winning candidate in the code form of the probe's summary. A CANDIDATE, not a decision.
"""

import os
import sys
from collections import Counter
from concurrent.futures import ProcessPoolExecutor
from datetime import date, datetime, timedelta
from pathlib import Path

import numpy as np

from rs_analysis.intraday import further_apart, session_elapsed, share_traded
from rs_domain import EASTERN, eastern_day
from rs_ingest.tools.intraday_backfill import SAME_BASIS_WITHIN
from rs_ingest.tools.record_dir import PLAN_FILE
from rs_ingest.tools.sweep_probe.store import slug
from rs_ingest.tools.volume_probe.payloads import (
    Candle,
    by_day,
    daily_candles,
    quote_volumes,
    volume_until,
)
from rs_ingest.tools.volume_probe.store import BENCHMARK, VolumeProbeDir
from rs_ingest.tools.volume_probe.summary import (
    EVERY_SIZE,
    FULL_SESSION,
    MARK,
    TRIGGER_GROUPS,
)
from rs_sources import ExchangeCalendar
from rs_sources.schwab import five_minute_candles, schwab_symbol

VARIANTS = ("R", "RC", "PRC", "ALL")
CURVE_NAMES = ("present", *VARIANTS)
FLOORED = "$1M and over"
GROUPS = ((FLOORED, TRIGGER_GROUPS), ("all sizes", EVERY_SIZE), *((name, (name,)) for name in EVERY_SIZE))
MARKS = FULL_SESSION // MARK
GRID = np.arange(MARKS + 1) / MARKS
# Columns of a stock-day's row: the daily bar, the four totals, then the volume by each mark
# then by the close with the bar that starts there, and last the daily close (NaN where the price
# bands leave the day out).
DAILY, TOTALS, CUM = 0, slice(1, 5), slice(5, 5 + MARKS + 1)
PRICE = 5 + MARKS + 1
WIDTH = PRICE + 1
# Each with the least close it holds.
PRICE_BANDS = (("under $5", 0.0), ("$5 to $20", 5.0), ("$20 to $100", 20.0), ("$100 to $300", 100.0), ("over $300", 300.0))
BAND_GROUPS = (("all sizes", EVERY_SIZE), *((name, (name,)) for name in ("$10M to $100M", "$100M and over")))
BAND_VARIANTS = ("RC", "ALL")
LEAST_DAYS = 5  # a stock's days, for its own spread
LEAST_STOCKS = 10  # a session's stocks, for its median share
AT_OR_OVER = 1.5
WORKERS = 4

_out: VolumeProbeDir  # set in each worker


def progress(text: str) -> None:
    print(text, file=sys.stderr, flush=True)


# ---- reading


def row_of(bars, opens: datetime, closes: datetime, daily: float, price: float = np.nan) -> np.ndarray:
    """One stock-day's row; `bars` are the day's five-minute bars in time order."""
    starts = np.array([bar.start.timestamp() for bar in bars])
    volumes = np.array([bar.volume for bar in bars], dtype=float)
    summed = np.concatenate(([0.0], np.cumsum(volumes)))
    marks = (closes - opens) // MARK
    moments = [(opens + MARK * n).timestamp() for n in range(1, marks + 1)]
    pre = summed[np.searchsorted(starts, opens.timestamp())]
    to_close = summed[np.searchsorted(starts, closes.timestamp())]
    with_close = summed[np.searchsorted(starts, closes.timestamp(), side="right")]
    row = np.full(WIDTH, np.nan)
    row[DAILY] = daily
    row[TOTALS] = (to_close - pre, with_close - pre, with_close, summed[-1])
    row[CUM][:marks] = summed[np.searchsorted(starts, moments)]
    row[CUM][-1] = with_close
    row[PRICE] = price
    return row


def start_worker(root: str) -> None:
    global _out
    _out = VolumeProbeDir(Path(root))


def read_stock(job):
    """One stock's history and sizing daily bars, each read once: its stock-days and what was left out."""
    symbol, group, hours = job
    left: Counter[str] = Counter()
    history, daily = _out.latest(f"history/{slug(symbol)}"), _out.latest(f"daily/{slug(symbol)}")
    if history is None or not history.ok:
        left["stocks without a history"] += 1
        return group, [], np.empty((0, WIDTH)), left
    totals: dict[date, Candle] = {}
    before = None
    if daily is not None and daily.ok:
        before = eastern_day(datetime.fromisoformat(daily.at))
        totals = {d: found[-1] for d, found in by_day(daily_candles(_out.payload(daily))).items()}
    fetched, _ = five_minute_candles(_out.payload(history))
    days, rows = [], []
    bars_by_day = by_day(fetched.bars)
    for day in sorted(bars_by_day.keys() | fetched.broken_days):
        if before is not None and day >= before:
            left["stock-days of the running session (no whole daily bar)"] += 1
        elif day in fetched.broken_days:
            left["stock-days with a bad bar"] += 1
        elif day not in totals or totals[day].volume <= 0:
            left["stock-days with no daily bar"] += 1
        elif day not in hours:
            left["stock-days outside a session"] += 1
        else:
            days.append(day)
            opens, closes = hours[day]
            bars, close = bars_by_day[day], totals[day].close
            last = next((b.close for b in reversed(bars) if opens <= b.start < closes), None)
            price = np.nan
            if last is None:
                left["price bands: no regular bar"] += 1
            elif not close > 0 or further_apart(close, last, SAME_BASIS_WITHIN):
                left["price bands: split check"] += 1
            else:
                price = close
            rows.append(row_of(bars, opens, closes, totals[day].volume, price))
    return group, days, np.array(rows).reshape(-1, WIDTH), left


class History:
    """Every sampled stock's stock-days in one table."""

    def __init__(self, found: list, hours: dict) -> None:
        self.table = np.concatenate([rows for _, _, rows, _ in found] or [np.empty((0, WIDTH))])
        self.group = np.array([g for g, days, _, _ in found for _ in days], dtype=object)
        self.stock = np.array([i for i, (_, days, _, _) in enumerate(found) for _ in days], dtype=int)
        self.day = np.array([d for _, days, _, _ in found for d in days], dtype=object)
        self.full = np.array([hours[d][1] - hours[d][0] >= FULL_SESSION for d in self.day], dtype=bool)

    def of(self, groups) -> np.ndarray:
        return np.isin(self.group, groups)

    def coverage(self, variant: str) -> np.ndarray:
        return self.table[:, 1 + VARIANTS.index(variant)] / self.table[:, DAILY]

    def shares(self, name: str, groups) -> tuple[np.ndarray, np.ndarray]:
        """Full-day stock-days' share by each mark (and with the close's bar), and which rows they are."""
        column = DAILY if name == "present" else 1 + VARIANTS.index(name)
        which = np.flatnonzero(self.full & self.of(groups) & (self.table[:, column] > 0))
        return self.table[which, CUM] / self.table[which, column, None], which


class Curve:
    def __init__(self, shares: np.ndarray) -> None:
        self.shares = shares
        self.medians = np.median(shares, axis=0) if len(shares) else None

    def at(self, elapsed: float) -> float:
        points = list(zip(GRID[1:], self.medians[:MARKS], strict=True))
        return share_traded(points, elapsed)


class Session:
    """The compared session: per compared stock of the sample, what each call says."""

    def __init__(self, out: VolumeProbeDir, plan, calendar) -> None:
        day = plan.session_day
        opens, closes = calendar.session_open(day), calendar.session_close(day)
        groups = {s: g for g, symbols in (plan.sample or {}).items() for s in symbols}
        compared = [s for s in plan.compared if s != BENCHMARK and s in groups]
        self.compared = len(compared)
        self.left: Counter[str] = Counter()

        def payload(key: str):
            record = out.latest(plan.key(key))
            return (None, None) if record is None or not record.ok else (out.payload(record), record)

        def day_bars(key: str):
            answer, _ = payload(key)
            if answer is None:
                return None, "missing"
            history, _ = five_minute_candles(answer)
            if day in history.broken_days:
                return None, "with a bad bar"
            found = by_day(history.bars).get(day)
            return (found, None) if found else (None, "missing")

        daily, after = {}, {}
        for symbol in compared:
            answer, _ = payload(f"after/daily/{slug(symbol)}")
            found = by_day(daily_candles(answer)).get(day) if answer else None
            if not found or found[-1].volume <= 0:
                self.left["stocks with no daily bar for the session"] += 1
                continue
            daily[symbol] = found[-1].volume
            bars, why = day_bars(f"after/bars/{slug(symbol)}")
            if bars is None:
                self.left[f"stocks with the session's five-minute bars {why} (after it)"] += 1
                continue
            after[symbol] = row_of(bars, opens, closes, daily[symbol])

        keys = sorted(
            (r.key for r in out.latest_records if r.key.startswith(plan.key("round/")) and r.key.endswith("/quote")),
            key=lambda key: int(key.split("/")[-2]),
        )
        self.rounds: list[tuple[int, str, float]] = []  # number, ET time, share of the session elapsed
        self.cases: list[dict] = []
        for key in keys:
            number = int(key.split("/")[-2])
            answer, record = payload(key.removeprefix(f"{day.isoformat()}/"))
            if answer is None:
                self.left["rounds with no usable quote"] += 1
                continue
            moment = datetime.fromisoformat(record.at)
            elapsed = session_elapsed(moment, opens, closes)
            self.rounds.append((number, moment.astimezone(EASTERN).strftime("%H:%M"), elapsed))
            volumes = quote_volumes(answer)
            for symbol, total in daily.items():
                volume = volumes.get(schwab_symbol(symbol))
                if volume is None:
                    self.left["stock-rounds with no quote"] += 1
                    continue
                case = {"round": number, "group": groups[symbol], "elapsed": elapsed, "share": volume / total}
                self.cases.append(case)
                bars, why = day_bars(f"round/{number:02d}/bars/{slug(symbol)}")
                if bars is None:
                    self.left[f"stock-rounds with bars {why} (B only)"] += 1
                    continue
                by_then = volume_until(bars, moment)
                if by_then <= 0 or symbol not in after:
                    continue
                case["unscaled"] = volume / by_then
                for name, summed in zip(VARIANTS, after[symbol][TOTALS], strict=True):
                    if summed > 0:
                        case[name] = volume / (by_then * total / summed)

        answer, _ = payload("close/quote")
        volumes = quote_volumes(answer) if answer else {}
        self.close = [
            {"symbol": i, "group": groups[s], "share": volumes[schwab_symbol(s)] / total}
            for i, (s, total) in enumerate(daily.items())
            if schwab_symbol(s) in volumes
        ]

    def values(self, key: str, groups=EVERY_SIZE, number: int | None = None) -> list[float]:
        return [
            c[key]
            for c in self.cases
            if key in c and c["group"] in groups and (number is None or c["round"] == number)
        ]


# ---- printing


def figure(values, digits: int = 2) -> str:
    if len(values) == 0:
        return "-"
    p10, p25, p50, p75, p90 = (f"{v:.{digits}f}" for v in np.percentile(values, (10, 25, 50, 75, 90)))
    return f"{p50} [{p10} {p25} {p75} {p90}]"


def table(first: str, names, rows, digits: int = 2) -> list[str]:
    """Rows of (label, one list of values per column), with n once when the columns agree."""
    cells = [[first, *names, "n"]]
    for label, columns in rows:
        counts = [len(c) for c in columns]
        n = str(counts[0]) if len(set(counts)) == 1 else "/".join(map(str, counts))
        cells.append([label, *(figure(c, digits) for c in columns), n])
    widths = [max(len(row[i]) for row in cells) for i in range(len(cells[0]))]
    return ["  " + " | ".join(c.ljust(w) for c, w in zip(row, widths, strict=True)).rstrip() for row in cells]


def round_label(number: int, clock: str, elapsed: float) -> str:
    return f"round {number} {clock} ({elapsed:.3f})"


def section_a(s: Session) -> list[str]:
    rows = [(round_label(n, t, e), [s.values("share", number=n)]) for n, t, e in s.rounds]
    rows += [(label, [s.values("share", groups)]) for label, groups in GROUPS]
    rows.append(("just after close", [[c["share"] for c in s.close]]))
    rows.append((f"after close, {FLOORED}", [[c["share"] for c in s.close if c["group"] in TRIGGER_GROUPS]]))
    return ["", "A. True live share: quote volume / the session's daily bar", *table("cases", ["share"], rows, 3)]


def section_b(s: Session) -> tuple[list[str], str | None]:
    names = ("unscaled", *VARIANTS)
    lines = ["", "B. Quote / (five-minute volume by the quote x daily / total); 1 = they agree"]
    rows = [(round_label(n, t, e), [s.values(v, number=n) for v in names]) for n, t, e in s.rounds]
    rows += [(label, [s.values(v, groups) for v in names]) for label, groups in GROUPS]
    lines += table("cases", names, rows)
    for label, groups in GROUPS[:2]:
        within = []
        for name in names:
            values = np.array(s.values(name, groups))
            if len(values):
                off = np.abs(values - 1)
                within.append(f"{name} {np.mean(off <= 0.10):.0%}/{np.mean(off <= 0.25):.0%}")
        lines.append(f"  Within 10% / 25% of 1, {label}: " + (", ".join(within) or "not measured"))
    measured = {v: np.array(s.values(v, TRIGGER_GROUPS)) for v in VARIANTS}
    measured = {v: found for v, found in measured.items() if len(found)}
    if not measured:
        return [*lines, "  Winner: not measured"], None
    nearest = min(measured, key=lambda v: abs(np.median(measured[v]) - 1))
    spread = {v: (np.percentile(f, 90) - np.percentile(f, 10)) / np.median(f) for v, f in measured.items()}
    tightest = min(spread, key=spread.get)
    lines.append(
        f"  {FLOORED}: median nearest 1 is {nearest} ({np.median(measured[nearest]):.3f}); "
        f"tightest (p90-p10)/median is {tightest} ({spread[tightest]:.3f}). Winner taken: {nearest}"
    )
    return lines, nearest


def section_c(h: History) -> list[str]:
    cover = {v: h.coverage(v) for v in VARIANTS}
    days, within, between = [], [], []
    for label, groups in GROUPS:
        which = h.of(groups)
        stocks = [np.flatnonzero(h.stock == i) for i in np.unique(h.stock[which])]
        stocks = [rows for rows in stocks if len(rows) >= LEAST_DAYS]
        own, medians = [], []
        for v in VARIANTS:
            quartiles = [np.percentile(cover[v][rows], (25, 50, 75)) for rows in stocks]
            own.append([(high - low) / mid for low, mid, high in quartiles if mid > 0])
            medians.append([mid for _, mid, _ in quartiles])
        days.append((label, [cover[v][which] for v in VARIANTS]))
        within.append((label, own))
        between.append((label, medians))
    months = sorted({(d.year, d.month) for d in h.day})
    floored = h.of(TRIGGER_GROUPS)
    by_month = []
    for year, month in months:
        which = floored & np.array([(d.year, d.month) == (year, month) for d in h.day], dtype=bool)
        by_month.append((f"{year}-{month:02d}", [cover[v][which] for v in VARIANTS]))
    return [
        "",
        "C. Coverage: five-minute total / daily bar, over the history's stock-days",
        *table("stock-days", VARIANTS, days),
        "  Within a stock across days: each stock's (p75-p25)/median, over stocks",
        *table("stocks", VARIANTS, within),
        "  Between stocks: each stock's median coverage, over stocks",
        *table("stocks", VARIANTS, between),
        f"  By month, stock-days of {FLOORED}",
        *table("month", VARIANTS, by_month),
    ]


def ranks(values: np.ndarray) -> np.ndarray:
    """1 up; ties share the mean of their places."""
    _, which, counts = np.unique(values, return_inverse=True, return_counts=True)
    return (np.cumsum(counts) - (counts - 1) / 2)[which]


def section_c_price(h: History, left: Counter) -> list[str]:
    price = h.table[:, PRICE]
    edges = [least for _, least in PRICE_BANDS[1:]]
    band = np.where(np.isnan(price), -1, np.searchsorted(edges, price, side="right"))
    cover = {v: h.coverage(v) for v in BAND_VARIANTS}
    rows, counts = [], []
    for label, groups in BAND_GROUPS:
        which = h.of(groups)
        for index, (name, _) in enumerate(PRICE_BANDS):
            inside = np.flatnonzero(which & (band == index))
            stocks = [inside[h.stock[inside] == i] for i in np.unique(h.stock[inside])]
            rows.append((f"{label}, {name}", [[np.median(cover[v][d]) for d in stocks] for v in BAND_VARIANTS]))
            counts.append(len(inside))
    header, *cells = table("stocks of", BAND_VARIANTS, rows)
    lines = [header + " (stocks), stock-days", *(f"{line}, {n}" for line, n in zip(cells, counts, strict=True))]

    priced = ~np.isnan(price)
    correlations = []
    for name in EVERY_SIZE:
        inside = np.flatnonzero(priced & h.of((name,)))
        stocks = [inside[h.stock[inside] == i] for i in np.unique(h.stock[inside])]
        prices = ranks(np.array([np.median(price[d]) for d in stocks]))
        found = []
        for v in BAND_VARIANTS:
            coverage = ranks(np.array([np.median(cover[v][d]) for d in stocks]))
            if len(stocks) > 2 and np.ptp(coverage) and np.ptp(prices):
                found.append(f"{v} {np.corrcoef(coverage, prices)[0, 1]:+.2f}")
            else:
                found.append(f"{v} -")
        correlations.append(f"    {name}: {', '.join(found)} (n={len(stocks)} stocks)")
    out = ", ".join(f"{why.split(': ')[1]} {n}" for why, n in sorted(left.items()) if why.startswith("price bands"))
    return [
        "  Coverage by price band (the day's daily close; each stock's median over its days in the band)",
        f"  Stock-days left out of the bands: {out or 'none'}",
        *lines,
        "  Rank correlation of a stock's median coverage with its median price, within a size group",
        *correlations,
        "  This can support or weaken the odd-lot explanation, not prove it: the bars carry no trade sizes.",
    ]


def section_d(curves: dict) -> list[str]:
    lines = [
        "",
        f"D. Curves: median share (%) by each 15-minute mark, full days; marks 1 to {MARKS} of the session",
    ]
    for label, _ in GROUPS:
        for name in CURVE_NAMES:
            curve = curves[label][name]
            if curve.medians is None:
                lines.append(f"  {label:<14} {name:<7} none")
                continue
            cells = " ".join(f"{100 * v:.1f}" for v in curve.medians[:MARKS])
            lines.append(f"  {label:<14} {name:<7} n={len(curve.shares):<6} {cells}")
    return lines


def ratios(s: Session, curve: Curve, groups, number: int | None = None) -> list[float]:
    if curve.medians is None:
        return []
    return [
        c["share"] / at
        for c in s.cases
        if c["group"] in groups and (number is None or c["round"] == number) and (at := curve.at(c["elapsed"])) > 0
    ]


def day_to_day(h: History, elapsed: float, name: str) -> list[float]:
    """Each session's median share at `elapsed`, over the median session's."""
    shares, which = h.shares(name, TRIGGER_GROUPS)
    if not len(shares):
        return []
    grid = np.column_stack((np.zeros(len(shares)), shares[:, :MARKS]))
    low = min(int(np.searchsorted(GRID, elapsed, side="right")) - 1, MARKS - 1)
    weight = (elapsed - GRID[low]) * MARKS
    at = grid[:, low] * (1 - weight) + grid[:, low + 1] * weight
    sessions: dict[date, list[float]] = {}
    for day, value in zip(h.day[which], at, strict=True):
        sessions.setdefault(day, []).append(value)
    medians = np.array([np.median(v) for v in sessions.values() if len(v) >= LEAST_STOCKS])
    usual = np.median(medians) if len(medians) else 0
    return list(medians / usual) if usual > 0 else []


def section_e(s: Session, h: History, curves: dict) -> list[str]:
    shared = curves[FLOORED]
    rows = [
        (round_label(n, t, e), [ratios(s, shared[c], TRIGGER_GROUPS, n) for c in CURVE_NAMES])
        for n, t, e in s.rounds
    ]
    rows += [(label, [ratios(s, shared[c], groups) for c in CURVE_NAMES]) for label, groups in GROUPS]
    spread = [(round_label(n, t, e), [day_to_day(h, e, c) for c in CURVE_NAMES]) for n, t, e in s.rounds]
    return [
        "",
        f"E. Live share / curve (the one {FLOORED} curve throughout); 1 = the curve is right",
        f"  Rounds are of {FLOORED}; the rows below them pool all rounds",
        *table("cases", CURVE_NAMES, rows),
        f"  Day to day in the history, {FLOORED}: a session's median share / the usual one (n = sessions)",
        *table("at", CURVE_NAMES, spread),
        "  One session cannot separate a wrong curve from an unusual day.",
    ]


def section_f(s: Session, curves: dict) -> list[str]:
    lines = ["", f"F. Live volume multiple, {FLOORED}, the session's own daily bar as normal (right is about 1)"]
    for name in CURVE_NAMES:
        found = np.array(ratios(s, curves[FLOORED][name], TRIGGER_GROUPS))
        over = f"{np.mean(found >= AT_OR_OVER):.1%}" if len(found) else "-"
        lines.append(f"  {name:<7} {figure(found)} n={len(found)}; at {AT_OR_OVER}x and over: {over}")
    return lines


def section_g(s: Session, curves: dict) -> list[str]:
    quotes = [c["share"] for c in s.close if c["group"] in TRIGGER_GROUPS]
    rows = []
    for name in CURVE_NAMES:
        curve = curves[FLOORED][name]
        if curve.medians is None:
            rows.append((name, [[], [], [], []]))
            continue
        final, with_close = curve.medians[MARKS - 1], curve.medians[MARKS]
        rows.append(
            (
                name,
                [
                    curve.shares[:, MARKS - 1],
                    [q / final for q in quotes if final > 0],
                    curve.shares[:, MARKS],
                    [q / with_close for q in quotes if with_close > 0],
                ],
            )
        )
    return [
        "",
        f"G. The final mark, {FLOORED}. Quote just after the close / daily: {figure(quotes, 3)} n={len(quotes)}",
        "  Curve shares are over stock-days; `quote /` is each stock's quote share / the curve's median",
        *table("curve", ("at 1.0", "quote / it", "with the close's bar", "quote / that"), rows, 3),
    ]


def section_h(h: History, curves: dict, winner: str | None) -> list[str]:
    lines = ["", "H. CANDIDATE curves in code form, one per coverage; the code would take one"]
    if winner is None:
        return [*lines, "  none: B measured no candidate"]
    for label, groups in GROUPS[1::-1]:
        curve = curves[label][winner]
        if curve.medians is None:
            lines.append(f"  none for {label}: no full-day stock-days")
            continue
        _, which = h.shares(winner, groups)
        cells = [f"({x:.4f}, {y:.4f})," for x, y in zip(GRID[1:], curve.medians[:MARKS], strict=True)]
        lines += [
            f"# CANDIDATE, {label}: five-minute volume by the mark / the day's {winner} five-minute total.",
            f"# {len(which)} stock-days of {len(np.unique(h.stock[which]))} stocks, "
            f"{min(h.day[which])} to {max(h.day[which])}.",
            "VOLUME_CURVE: tuple[tuple[float, float], ...] = (",
            *("    " + " ".join(cells[i : i + 4]) for i in range(0, len(cells), 4)),
            ")",
        ]
    return lines


def main() -> None:
    if len(sys.argv) != 2:
        sys.exit("usage: python volume_sources.py PROBE_DIR")
    root = Path(sys.argv[1])
    if not (root / PLAN_FILE).is_file():
        sys.exit(f"no {PLAN_FILE} in {root}: not a volume probe directory")
    out = VolumeProbeDir(root)
    plan = out.load_plan()
    if plan is None or plan.sample is None:
        sys.exit("the probe has not drawn its sample: nothing to analyse")
    calendar = ExchangeCalendar()
    # Longer than the history the probe asks for.
    hours = {
        d: (calendar.session_open(d), calendar.session_close(d))
        for d in calendar.sessions_in_range(plan.session_day - timedelta(days=450), plan.session_day)
    }

    jobs = [(s, g, hours) for g, symbols in plan.sample.items() for s in symbols if s != BENCHMARK]
    found = []
    workers = max(1, min(WORKERS, os.cpu_count() or 1))
    progress(f"reading {len(jobs)} histories with {workers} processes")
    with ProcessPoolExecutor(workers, initializer=start_worker, initargs=(str(root),)) as pool:
        for result in pool.map(read_stock, jobs, chunksize=2):
            found.append(result)
            if len(found) % 50 == 0 or len(found) == len(jobs):
                progress(f"  {len(found)} of {len(jobs)}")
    left = sum((result[3] for result in found), Counter())
    h = History(found, hours)
    del found
    progress("reading the compared session")
    s = Session(out, plan, calendar)
    progress("computing")
    curves = {label: {c: Curve(h.shares(c, groups)[0]) for c in CURVE_NAMES} for label, groups in GROUPS}

    lines = [
        "Volume sources (read-only analysis of a volume probe directory)",
        f"  Session compared: {plan.session_day.isoformat()}; {s.compared} stocks, {len(s.rounds)} rounds; SPY left out",
        "  Sample: " + ", ".join(f"{name} {len(plan.sample.get(name, ()))}" for name in EVERY_SIZE),
        f"  History: {len(h.table)} stock-days of {len(np.unique(h.stock))} stocks"
        + (f", {min(h.day)} to {max(h.day)}; {int((~h.full).sum())} on half days" if len(h.day) else ""),
        "  Left out, history: " + (", ".join(f"{why} {n}" for why, n in sorted(left.items()) if not why.startswith("price bands")) or "nothing"),
        "  Left out, session: " + (", ".join(f"{why} {n}" for why, n in sorted(s.left.items())) or "nothing"),
        "  Figures are median [p10 p25 p75 p90]; R, RC, PRC, ALL are the five-minute totals (see the script)",
    ]
    lines += section_a(s)
    b, winner = section_b(s)
    lines += b
    lines += section_c(h)
    lines += section_c_price(h, left)
    lines += section_d(curves)
    lines += section_e(s, h, curves)
    lines += section_f(s, curves)
    lines += section_g(s, curves)
    lines += section_h(h, curves, winner)
    print("\n".join(lines))


if __name__ == "__main__":
    main()
