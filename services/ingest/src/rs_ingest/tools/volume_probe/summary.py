"""The summary: what a probe directory answers, as counts, times, shares and ratios only.

No symbols, prices or volumes, so the output can be pasted into an issue. It reads whatever
a run (or a partial run) left and says what is missing.

A volume curve is the median, over stock-days, of the share of the daily bar's volume that
the five-minute bars had reached by each 15-minute mark. Marks are placed by the share of the
session elapsed. SPY is compared live but is not part of a curve.
"""

import statistics
from collections import Counter
from collections.abc import Sequence
from dataclasses import dataclass, field
from datetime import date, datetime, timedelta
from pathlib import Path

import numpy as np

from rs_analysis.intraday import share_traded
from rs_domain import EASTERN, TradingCalendar, eastern_day
from rs_ingest.tools.record_dir import PLAN_FILE
from rs_ingest.tools.sweep_probe.store import slug
from rs_ingest.tools.volume_probe.payloads import (
    BUCKET,
    Candle,
    by_day,
    daily_candles,
    five_minute_days,
    quote_volumes,
    volume_until,
)
from rs_ingest.tools.volume_probe.store import (
    BENCHMARK,
    SIZE_GROUPS,
    Plan,
    Record,
    VolumeProbeDir,
)
from rs_sources.schwab import FiveMinuteBar, five_minute_candles, schwab_symbol

MARK = timedelta(minutes=15)
FULL_SESSION = timedelta(hours=6, minutes=30)
# A median ratio this close to 1 counts as the two counting volume the same way.
AGREES_WITHIN = 0.02
EVERY_SIZE = tuple(name for name, _ in SIZE_GROUPS)
# Size groups whose stocks a Volume surge could be about.
TRIGGER_GROUPS = tuple(name for name, least in SIZE_GROUPS if least >= 1e6)
# The curves offered in code form: what each is called, the size groups in it, and what it covers.
CURVES = (
    ("all sizes", EVERY_SIZE, "every sampled stock, those under $1M included"),
    ("$1M and over", TRIGGER_GROUPS, "the Trigger's floor; stocks under $1M left out"),
)

LIVE_SUMS = ("regular hours", "with extended hours")
DAY_SUMS = ("regular hours", "regular and the bar at the close", "pre-market and regular", "all extended hours")


def _percent(value: float) -> str:
    return f"{100 * value:.1f}%"


def _spread(values: Sequence[float]) -> str:
    if not values:
        return "none measured"
    return (
        f"median {statistics.median(values):.3f} (p10 {np.percentile(values, 10):.3f}, "
        f"p90 {np.percentile(values, 90):.3f}, n={len(values)})"
    )


def _verdict(ratios: dict[str, list[float]]) -> tuple[str | None, str]:
    """The sum whose median ratio is closest to 1, and the line that says so."""
    measured = {name: statistics.median(values) for name, values in ratios.items() if values}
    if not measured:
        return None, "  Agrees: not measured"
    best = min(measured, key=lambda name: abs(measured[name] - 1))
    if abs(measured[best] - 1) <= AGREES_WITHIN:
        return best, f"  Agrees: {best}"
    return best, f"  Agrees: none within {_percent(AGREES_WITHIN)}; closest is {best}"


@dataclass
class _Histories:
    """What one pass over the sample's five-minute histories keeps of them."""

    sizes: list[float] = field(default_factory=list)  # MB, per stock
    times: list[float] = field(default_factory=list)
    depths: list[int] = field(default_factory=list)  # calendar days back
    sessions: list[int] = field(default_factory=list)
    holes: list[int] = field(default_factory=list)  # sessions missing inside the span
    first_bars: dict[str, datetime] = field(default_factory=dict)
    # Per sum and (size group, half day): each stock-day's share traded by each mark.
    shares: dict[str, dict[tuple[str, bool], list[list[float]]]] = field(
        default_factory=lambda: {name: {} for name in LIVE_SUMS}
    )
    # The sessions and stocks behind the rows, per (size group, half day).
    days: dict[tuple[str, bool], set[date]] = field(default_factory=dict)
    stocks: dict[tuple[str, bool], set[str]] = field(default_factory=dict)

    def rows(self, summed: str, groups: Sequence[str], *, half: bool) -> list[list[float]]:
        return [row for group in groups for row in self.shares[summed].get((group, half), [])]

    def curve_days(self, groups: Sequence[str], *, half: bool) -> set[date]:
        return set[date]().union(*(self.days.get((group, half), set()) for group in groups))

    def stock_count(self, groups: Sequence[str], *, half: bool) -> int:
        return sum(len(self.stocks.get((group, half), ())) for group in groups)


def _spreads(rows: list[list[float]]) -> list[str]:
    """Each mark's median over the stock-days with its quartiles."""
    cells = []
    for column in zip(*rows, strict=True):
        low, high = np.percentile(column, (25, 75))
        cells.append(f"{_percent(statistics.median(column))} ({_percent(low)}-{_percent(high)})")
    return cells


def _medians(rows: list[list[float]]) -> list[float]:
    """The median of each mark over the stock-days."""
    return [statistics.median(column) for column in zip(*rows, strict=True)]


class _Summary:
    def __init__(self, out: VolumeProbeDir, plan: Plan, calendar: TradingCalendar) -> None:
        self._out = out
        self._plan = plan
        self._calendar = calendar
        self.lines: list[str] = []

    def _add(self, *lines: str) -> None:
        self.lines.extend(lines)

    def _ok(self, key: str) -> Record | None:
        record = self._out.latest(key)
        return record if record is not None and record.ok else None

    def _bars(self, key: str) -> dict[date, list[FiveMinuteBar]]:
        record = self._ok(key)
        return {} if record is None else five_minute_days(self._out.payload(record))

    def _daily_bars(self, key: str) -> dict[date, list[Candle]]:
        record = self._ok(key)
        return {} if record is None else by_day(daily_candles(self._out.payload(record)))

    def build(self) -> str:
        self.header()
        self.batch()
        histories = self._scan_histories()
        self.history(histories)
        live = self.live()
        self.day_end()
        self.curves(histories, live)
        return "\n".join(self.lines) + "\n"

    def header(self) -> None:
        plan = self._plan
        statuses = Counter(str(record.status or "no answer") for record in self._out.latest_records)
        sample = plan.sample or {}
        self._add(
            "Volume probe summary",
            f"  Session compared: {plan.session_day.isoformat()}; seed {plan.seed}",
            f"  Universe: {plan.listings} listings, {plan.company_shares} company shares, {len(plan.pool)} drawn",
            "  Sample: "
            + (
                "not drawn yet"
                if plan.sample is None
                else ", ".join(f"{name} {len(sample.get(name, ()))}" for name, _ in SIZE_GROUPS)
            ),
            "  Calls: " + ", ".join(f"{status} x{count}" for status, count in sorted(statuses.items())),
        )

    def batch(self) -> None:
        records = sorted(
            (r for r in self._out.latest_records if r.key.startswith("batch/")),
            key=lambda r: r.asked or 0,
        )
        self._add("", "Quote call: symbols per call")
        for r in records:
            if r.ok:
                outcome = "accepted"
            elif r.status == 200:
                outcome = f"cut short ({r.returned} of {r.asked} answered)"
            else:
                outcome = f"refused ({r.status or r.detail or 'no answer'})"
            self._add(f"  {r.asked}: {outcome}, {r.latency_s or 0:.2f} s, {(r.bytes or 0) / 1e3:.0f} kB")
        largest = max((r.asked or 0 for r in records if r.ok), default=0)
        self._add(f"  Largest accepted: {largest or 'not measured'}")

    def _scan_histories(self) -> _Histories:
        """Every history read once: its depth and size, and its stock-days' shares of the curve."""
        kept = _Histories()
        groups = {symbol: group for group, symbols in (self._plan.sample or {}).items() for symbol in symbols}
        hours: dict[date, tuple[datetime, datetime] | None] = {}
        for symbol in (BENCHMARK, *self._plan.sampled):
            record = self._ok(f"history/{slug(symbol)}")
            if record is None:
                continue
            fetched, _ = five_minute_candles(self._out.payload(record))
            if not fetched.bars:
                continue
            history = by_day(fetched.bars)
            # What Schwab returned, days with a bad bar included; the curve leaves those out.
            days = sorted(history.keys() | fetched.broken_days)
            kept.sizes.append((record.bytes or 0) / 1e6)
            kept.times.append(record.latency_s or 0.0)
            kept.depths.append((eastern_day(datetime.fromisoformat(record.at)) - days[0]).days)
            kept.sessions.append(len(days))
            kept.holes.append(len(set(self._calendar.sessions_in_range(days[0], days[-1])) - set(days)))
            kept.first_bars[symbol] = fetched.bars[0].start
            daily = self._ok(f"daily/{slug(symbol)}")
            if symbol not in groups or daily is None:
                continue
            before = eastern_day(datetime.fromisoformat(daily.at))
            totals = {d: found[-1].volume for d, found in self._daily_bars(daily.key).items() if d < before}
            for day, bars in history.items():
                total = totals.get(day)
                if not total or day in fetched.broken_days:
                    continue
                if day not in hours:
                    hours[day] = (
                        (self._calendar.session_open(day), self._calendar.session_close(day))
                        if self._calendar.is_session(day)
                        else None
                    )
                if (session := hours[day]) is None:
                    continue
                opens, closes = session
                half = closes - opens < FULL_SESSION
                kept.days.setdefault((groups[symbol], half), set()).add(day)
                kept.stocks.setdefault((groups[symbol], half), set()).add(symbol)
                marks = [opens + MARK * n for n in range(1, (closes - opens) // MARK + 1)]
                for name, first in zip(LIVE_SUMS, (opens, None), strict=True):
                    counted = [b for b in bars if first is None or b.start >= first]
                    kept.shares[name].setdefault((groups[symbol], half), []).append(
                        _shares_by(counted, marks, total)
                    )
        return kept

    def history(self, kept: _Histories) -> None:
        self._add("", "Five-minute history: one call per stock")
        if not kept.sizes:
            self._add("  none captured")
            return
        self._add(
            f"  Stocks: {len(kept.sizes)}",
            f"  Goes back (calendar days): median {statistics.median(kept.depths):.0f}, max {max(kept.depths)}",
            f"  Sessions returned: median {statistics.median(kept.sessions):.0f}, max {max(kept.sessions)}; "
            f"sessions missing inside the span: median {statistics.median(kept.holes):.0f}, max {max(kept.holes)}",
            f"  Size: median {statistics.median(kept.sizes):.2f} MB, max {max(kept.sizes):.2f} MB",
            f"  Time: median {statistics.median(kept.times):.2f} s, max {max(kept.times):.2f} s",
        )
        answered, more = 0, 0
        for symbol in self._plan.checked:
            older = self._ok(f"older/{slug(symbol)}")
            if older is None or (first := kept.first_bars.get(symbol)) is None:
                continue
            answered += 1
            more += any(bar.start < first for bar in five_minute_candles(self._out.payload(older))[0].bars)
        if not answered:
            self._add("  One call returns the whole history: not checked")
        else:
            self._add(
                f"  One call returns the whole history: {'NO' if more else 'yes'} "
                f"({more} of {answered} older windows held earlier bars)"
            )

    def _sums(self, bars: list[FiveMinuteBar], moment: datetime) -> dict[str, float]:
        opens = self._calendar.session_open(self._plan.session_day)
        return dict(
            zip(LIVE_SUMS, (volume_until([b for b in bars if b.start >= opens], moment), volume_until(bars, moment)), strict=True)
        )

    def _compare(self, quote_key: str, bars: str, moment: datetime | None = None) -> dict[str, list[float]]:
        """Quote volume over the bars' sum at the moment of the quote (or `moment`), per stock;
        `bars` is the session's call that holds them."""
        ratios: dict[str, list[float]] = {name: [] for name in LIVE_SUMS}
        quote = self._ok(self._plan.key(quote_key))
        if quote is None:
            return ratios
        volumes = quote_volumes(self._out.payload(quote))
        for symbol in self._plan.compared:
            found = self._bars(self._plan.key(f"{bars}/{slug(symbol)}")).get(self._plan.session_day, [])
            volume = volumes.get(schwab_symbol(symbol))
            if volume is None or not found:
                continue
            for name, total in self._sums(found, moment or datetime.fromisoformat(quote.at)).items():
                if total > 0:
                    ratios[name].append(volume / total)
        return ratios

    def live(self) -> str | None:
        ratios: dict[str, list[float]] = {name: [] for name in LIVE_SUMS}
        taken = []
        for number, quote in enumerate(self._out.rounds(self._plan), start=1):
            found = self._compare(f"round/{number:02d}/quote", f"round/{number:02d}/bars")
            if any(found.values()):
                taken.append(datetime.fromisoformat(quote.at).astimezone(EASTERN).strftime("%H:%M"))
            for name, values in found.items():
                ratios[name] += values
        self._add("", "In market hours: live quote volume / five-minute bars summed to the same moment")
        self._add(f"  Rounds compared: {len(taken)}" + (f" (ET {', '.join(taken)})" if taken else ""))
        self._add(*(f"  {name}: {_spread(values)}" for name, values in ratios.items()))
        best, line = _verdict(ratios)
        self._add(line)

        close = self._calendar.session_close(self._plan.session_day)
        self._add("", "At the close: quote just after it / five-minute bars summed to the close")
        for moment, label in ((close, ""), (close + BUCKET, ", with the bar at the close")):
            at_close = self._compare("close/quote", "after/bars", moment)
            self._add(*(f"  {name}{label}: {_spread(values)}" for name, values in at_close.items()))
        return best

    def day_end(self) -> None:
        day = self._plan.session_day
        opens, closes = self._calendar.session_open(day), self._calendar.session_close(day)
        ratios: dict[str, list[float]] = {name: [] for name in DAY_SUMS}
        quotes: dict[str, list[float]] = {"close/quote": [], "evening/quote": []}
        volumes = {
            key: quote_volumes(self._out.payload(record))
            for key in quotes
            if (record := self._ok(self._plan.key(key))) is not None
        }
        for symbol in self._plan.compared:
            daily = self._daily_bars(self._plan.key(f"after/daily/{slug(symbol)}")).get(day)
            if not daily or daily[-1].volume <= 0:
                continue
            total = daily[-1].volume
            for key, found in volumes.items():
                if (volume := found.get(schwab_symbol(symbol))) is not None:
                    quotes[key].append(volume / total)
            bars = self._bars(self._plan.key(f"after/bars/{slug(symbol)}")).get(day, [])
            if not bars:
                continue
            sums = (
                sum(b.volume for b in bars if opens <= b.start < closes),
                sum(b.volume for b in bars if opens <= b.start <= closes),
                sum(b.volume for b in bars if b.start < closes),
                sum(b.volume for b in bars),
            )
            for name, summed in zip(DAY_SUMS, sums, strict=True):
                ratios[name].append(summed / total)
        self._add("", "After the close: volume / the session's daily bar")
        self._add(*(f"  five-minute, {name}: {_spread(values)}" for name, values in ratios.items()))
        self._add(
            f"  quote just after the close: {_spread(quotes['close/quote'])}",
            f"  quote after extended hours: {_spread(quotes['evening/quote'])}",
            _verdict(ratios)[1],
        )

    def curves(self, kept: _Histories, live: str | None) -> None:
        chosen = live or LIVE_SUMS[0]
        self._add("", "Share of the daily bar's volume traded by each mark (median over stock-days)")
        built = {label: kept.rows(chosen, groups, half=False) for label, groups, _ in CURVES}
        if not any(built.values()):
            self._add("  no stock-days captured")
            return
        for label, groups, _ in CURVES:
            if rows := built[label]:
                days = kept.curve_days(groups, half=False)
                self._add(
                    f"  Full days, {label}: {len(days)} sessions, {min(days)} to {max(days)}; "
                    f"{len(rows)} stock-days ({kept.stock_count(groups, half=False)} stocks)"
                )
        other = LIVE_SUMS[1 - LIVE_SUMS.index(chosen)]
        columns = {
            "$1M and over": kept.rows(chosen, TRIGGER_GROUPS, half=False),
            f"$1M and over, {other}": kept.rows(other, TRIGGER_GROUPS, half=False),
            "all sizes": built["all sizes"],
        }
        columns |= {name: kept.rows(chosen, (name,), half=False) for name in EVERY_SIZE}
        cells = {name: _spreads(rows) for name, rows in columns.items() if rows}
        why = "the sum that agrees best with the live quote" if live else "no live comparison to choose by"
        self._add(
            f"  Summed: {chosen} ({why}); each cell is median (p25-p75)",
            f"  elapsed | {' | '.join(cells)}",
        )
        marks = len(cells["all sizes"])
        for index in range(marks):
            row = " | ".join(column[index] for column in cells.values())
            self._add(f"  {(index + 1) / marks:7.3f} | {row}")
        for label, groups, _ in CURVES:
            if rows := built[label]:
                self._half_days(label, kept, chosen, groups, _medians(rows))
        self._code(kept, chosen, built)

    def _half_days(
        self, label: str, kept: _Histories, summed: str, groups: Sequence[str], curve: list[float]
    ) -> None:
        self._add("", f"Half days, {label}, against its full-day curve at the same share of the session elapsed")
        rows = kept.rows(summed, groups, half=True)
        if not rows:
            self._add("  none in the history")
            return
        self._add(
            f"  {len(kept.curve_days(groups, half=True))} sessions, {len(rows)} stock-days",
            "  elapsed | half days, full-day curve",
        )
        spreads = _spreads(rows)
        points = _points(curve)
        full = [share_traded(points, (n + 1) / len(spreads)) for n in range(len(spreads))]
        for index, (half, whole) in enumerate(zip(spreads, full, strict=True)):
            self._add(f"  {(index + 1) / len(spreads):7.3f} | {half}, {_percent(whole)}")

    def _code(self, kept: _Histories, summed: str, built: dict[str, list[list[float]]]) -> None:
        self._add("", "Curves in code form, one per coverage; the code takes one of them.")
        if missing := [label for label, rows in built.items() if not rows]:
            self._add(f"Only one can be built: no stock-days captured for the {', '.join(missing)} curve.")
        elif not kept.rows(summed, tuple(set(EVERY_SIZE) - set(TRIGGER_GROUPS)), half=False):
            self._add("No stock-days under $1M were captured, so the two curves are the same.")
        for label, groups, covers in CURVES:
            if not (rows := built[label]):
                continue
            days = kept.curve_days(groups, half=False)
            self._add(
                "",
                f"# Volume probe, {label} ({covers}):",
                f"# {len(rows)} stock-days of {kept.stock_count(groups, half=False)} stocks, "
                f"{min(days)} to {max(days)}, {summed}.",
                "# (share of the session elapsed, share of the day's volume traded by then)",
                "VOLUME_CURVE: tuple[tuple[float, float], ...] = (",
                *(f"    ({elapsed:.4f}, {share:.4f})," for elapsed, share in _points(_medians(rows))),
                ")",
            )


def _shares_by(bars: Sequence[FiveMinuteBar], marks: Sequence[datetime], total: int) -> list[float]:
    """The share of `total` the bars (in time order) had traded by each mark."""
    shares, summed, index = [], 0, 0
    for mark in marks:
        while index < len(bars) and bars[index].start < mark:
            summed += bars[index].volume
            index += 1
        shares.append(summed / total)
    return shares


def _points(curve: Sequence[float]) -> list[tuple[float, float]]:
    return [((index + 1) / len(curve), share) for index, share in enumerate(curve)]


def build_summary(root: Path, calendar: TradingCalendar) -> str:
    out = VolumeProbeDir(root) if (root / PLAN_FILE).is_file() else None
    plan = None if out is None else out.load_plan()
    if out is None or plan is None:
        return f"no {PLAN_FILE} in {root}: nothing to summarise (not a volume probe directory, or not started)\n"
    return _Summary(out, plan, calendar).build()
