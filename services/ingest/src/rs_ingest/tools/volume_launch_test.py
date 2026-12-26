"""The Volume surge launch test: how many stocks the rule hits, and whether each kind of hit
is followed by bigger moves than the same stocks ordinarily make.

    python -m rs_ingest.tools.volume_launch_test [--hits-only]

It reads RS_DB_URL, writes nothing (its transactions are
read-only) and prints counts and shares only, no stock, so its output can be pasted anywhere.
The rule is replayed once over every stored reading, live and backfilled.

The tuning part says only how many stocks hit, never what they did next: the multiples are
chosen on those counts, and `--hits-only` stops before any Outcome is read, so they can be
settled before the test is looked at. The test measures the same cases as the nightly job.
"""

import argparse
import asyncio
import sys
from collections import Counter
from collections.abc import AsyncIterator, Sequence
from dataclasses import dataclass, replace
from datetime import date, datetime, timedelta
from statistics import fmean, median

from pydantic import ValidationError
from pydantic_settings import BaseSettings, SettingsConfigDict
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from rs_analysis.intraday import VOLUME_CURVE
from rs_analysis.launch_test import CaseMove, Comparison, compare_with_ordinary
from rs_analysis.outcomes import BIG_MOVE, HORIZONS
from rs_analysis.volume_surge import (
    MOVE_MULTIPLE,
    RULE_VERSION,
    START_AFTER_OPEN,
    VOLUME_MULTIPLE,
    SubRule,
    is_price_move,
    is_unusual,
    volume_kind,
)
from rs_domain import (
    INTRADAY_POLL_MINUTES,
    Clock,
    SystemClock,
    TradingCalendar,
    VolumeKind,
    eastern_day,
    eastern_day_start,
    session_marks,
)
from rs_ingest.measured_triggers import volume_surge_measured
from rs_ingest.outcomes import discover_cases, measure_cases
from rs_ingest.volume_replay import replayed_chunks
from rs_ingest.volume_surge import VolumeDetector, VolumeSurgeSettings
from rs_persistence import IntradayRepository, build_engine, build_session_factory
from rs_sources import ExchangeCalendar

# The values tried beside the rule's own.
VOLUME_MULTIPLES = (2.0, VOLUME_MULTIPLE, 4.0, 5.0)
MOVE_MULTIPLES = (1.5, MOVE_MULTIPLE, 2.5, 3.0)
STARTS = (timedelta(minutes=15), START_AFTER_OPEN)
NEXT_MARK = timedelta(minutes=INTRADAY_POLL_MINUTES)

KIND_NAMES = {VolumeKind.VOLUME_ONLY: "volume only", VolumeKind.PRICE_MOVE: "price move"}


class Variables(BaseSettings):
    model_config = SettingsConfigDict(env_file=".env", extra="ignore")

    rs_db_url: str


@dataclass(frozen=True, slots=True)
class Reading:
    """What of one hit at the lowest multiple tried says whether it hits at another."""

    mark: datetime
    volume: int
    normal_by_time: float
    move_multiple: float | None
    # What fired at the rule's own move multiple.
    fired: tuple[SubRule, ...]

    def unusual(self, volume_multiple: float) -> bool:
        return is_unusual(self.volume, self.normal_by_time, volume_multiple)

    def kind(self, move_multiple: float) -> VolumeKind:
        moved = self.move_multiple is not None and is_price_move(self.move_multiple, move_multiple)
        return VolumeKind.PRICE_MOVE if moved else VolumeKind.VOLUME_ONLY


@dataclass(frozen=True)
class FirstHit:
    """A stock's first hit of a day under the rule, as the Outcomes take a replayed one."""

    ticker: str
    polled_at: datetime
    fired: tuple[SubRule, ...]
    rule_version: str = RULE_VERSION


@dataclass(frozen=True)
class Replayed:
    """The sessions with readings, and every stock's hits of each at the lowest multiple
    tried, from the earliest start compared, oldest first."""

    sessions: tuple[date, ...]
    hits: dict[tuple[str, date], list[Reading]]
    calendar: TradingCalendar

    def first_hits(self, start: timedelta, volume_multiple: float = VOLUME_MULTIPLE) -> dict[tuple[str, date], Reading]:
        opens = {day: self.calendar.session_open(day) + start for day in self.sessions}
        found = {}
        for key, readings in self.hits.items():
            first = next(
                (r for r in readings if r.mark >= opens[key[1]] and r.unusual(volume_multiple)), None
            )
            if first is not None:
                found[key] = first
        return found

    def per_day(self, firsts: dict[tuple[str, date], Reading], move_multiple: float, kind: VolumeKind) -> list[int]:
        """Stocks whose first hit of each session is of `kind`."""
        counts = Counter(day for (_, day), first in firsts.items() if first.kind(move_multiple) is kind)
        return [counts[day] for day in self.sessions]

    def price_moved(self, start: timedelta, volume_multiple: float, move_multiple: float) -> list[int]:
        """Stocks with a price-move hit at any mark of each session, first of the day or not:
        those that can post while volume only is withheld."""
        opens = {day: self.calendar.session_open(day) + start for day in self.sessions}
        counts = Counter(
            day
            for (_, day), readings in self.hits.items()
            if any(
                r.mark >= opens[day] and r.unusual(volume_multiple) and r.kind(move_multiple) is VolumeKind.PRICE_MOVE
                for r in readings
            )
        )
        return [counts[day] for day in self.sessions]


async def replay(
    session_factory: async_sessionmaker[AsyncSession],
    calendar: TradingCalendar,
    settings: VolumeSurgeSettings,
    curve: Sequence[tuple[float, float]],
    now: datetime,
) -> Replayed:
    wide = replace(settings, start=min(settings.start, *STARTS))
    detector = VolumeDetector(session_factory, calendar, wide, curve)
    sessions: list[date] = []
    hits: dict[tuple[str, date], list[Reading]] = {}
    async for days, found in replayed_chunks(
        session_factory, calendar, detector, now, multiple=min(VOLUME_MULTIPLES)
    ):
        async with session_factory() as session:
            readings = IntradayRepository(session)
            for day in days:
                if await readings.has_judged_readings(eastern_day_start(day), eastern_day_start(day + timedelta(days=1))):
                    sessions.append(day)
        for hit in found:
            inputs = hit.inputs
            hits.setdefault((hit.ticker, eastern_day(hit.polled_at)), []).append(
                Reading(hit.polled_at, inputs.volume, inputs.normal_by_time, inputs.move_multiple, hit.fired)
            )
    return Replayed(tuple(sessions), hits, calendar)


def _count(counts: Sequence[int]) -> str:
    return f"{median(counts):g} / {fmean(counts):.1f}" if counts else "n/a"


def _multiples_table(replayed: Replayed, start: timedelta) -> list[str]:
    lines = [
        "Stocks hit a session, by the kind of each stock's first hit of the day (median / mean).",
        "'any move' counts every stock with a price move at any reading, first hit or later.",
        "* marks the rule's own values.",
        f"  {'volume':<8}{'move':<8}{KIND_NAMES[VolumeKind.VOLUME_ONLY]:>16}{KIND_NAMES[VolumeKind.PRICE_MOVE]:>16}"
        f"{'any move':>16}",
    ]
    for volume in VOLUME_MULTIPLES:
        firsts = replayed.first_hits(start, volume)
        for move in MOVE_MULTIPLES:
            mark_volume = "*" if volume == VOLUME_MULTIPLE else " "
            mark_move = "*" if move == MOVE_MULTIPLE else " "
            cells = "".join(f"{_count(replayed.per_day(firsts, move, kind)):>16}" for kind in VolumeKind)
            any_move = _count(replayed.price_moved(start, volume, move))
            lines.append(f"  {f'{volume:g}x{mark_volume}':<8}{f'{move:g}x{mark_move}':<8}{cells}{any_move:>16}")
    return lines


async def _starts_table(session_factory: async_sessionmaker[AsyncSession], replayed: Replayed) -> list[str]:
    early_start, rule_start = (start // timedelta(minutes=1) for start in STARTS)
    lines = [
        f"Judging from {early_start} or {rule_start} minutes after the open, at the rule's values. 'held' is the share of",
        "the first judged reading's hits that still hit at the next one, of those with that reading;",
        "a price move has held only while it is still one. 'any move' is as above.",
        f"  {'start':<8}{'kind':<14}{'a session':>16}{'held 15 min later':>24}",
    ]
    for start in STARTS:
        firsts = replayed.first_hits(start)
        held: Counter[VolumeKind] = Counter()
        early: Counter[VolumeKind] = Counter()
        by_day: dict[date, dict[str, Reading]] = {}
        for (symbol, day), first in firsts.items():
            by_day.setdefault(day, {})[symbol] = first
        async with session_factory() as session:
            readings = IntradayRepository(session)
            for day in replayed.sessions:
                opens = replayed.calendar.session_open(day)
                mark = next(mark for mark in session_marks(replayed.calendar, day) if mark >= opens + start)
                at_mark = {symbol: first for symbol, first in by_day.get(day, {}).items() if first.mark == mark}
                observed = await readings.prices_at(list(at_mark), [mark + NEXT_MARK])
                for symbol, first in at_mark.items():
                    if (symbol, mark + NEXT_MARK) not in observed:
                        continue
                    kind = volume_kind(first.fired)
                    early[kind] += 1
                    held[kind] += any(
                        r.mark == mark + NEXT_MARK
                        and r.unusual(VOLUME_MULTIPLE)
                        and (kind is VolumeKind.VOLUME_ONLY or volume_kind(r.fired) is kind)
                        for r in replayed.hits[symbol, day]
                    )
        for kind in VolumeKind:
            share = f"{held[kind] / early[kind]:.0%} of {early[kind]}" if early[kind] else "no early hit"
            minutes = f"{start // timedelta(minutes=1)} min"
            lines.append(
                f"  {minutes:<8}{KIND_NAMES[kind]:<14}{_count(replayed.per_day(firsts, MOVE_MULTIPLE, kind)):>16}{share:>24}"
            )
        any_move = _count(replayed.price_moved(start, VOLUME_MULTIPLE, MOVE_MULTIPLE))
        lines.append(f"  {minutes:<8}{'any move':<14}{any_move:>16}")
    return lines


async def compare_kinds(
    session_factory: async_sessionmaker[AsyncSession],
    calendar: TradingCalendar,
    now: datetime,
    replayed: Replayed,
    start: timedelta,
) -> dict[VolumeKind, dict[int, Comparison]]:
    """Each kind's cases at each horizon against the same stocks' ordinary share."""

    async def history(_: async_sessionmaker[AsyncSession], __: datetime) -> AsyncIterator[FirstHit]:
        for (symbol, _day), first in replayed.first_hits(start).items():
            yield FirstHit(symbol, first.mark, first.fired)

    measured_trigger = volume_surge_measured(history)
    cases, _ = await discover_cases(session_factory, now, measured_trigger)
    results, _ = await measure_cases(session_factory, calendar, now, cases, measured_trigger)
    moves: dict[tuple[str, int], list[CaseMove]] = {}
    for case, of_case in results:
        for result in of_case:
            found = result.measure
            if found is None or found.move_multiple is None or found.ordinary_share is None:
                continue
            moves.setdefault((case.kind, result.horizon), []).append(
                CaseMove(case.day, found.move_multiple >= BIG_MOVE, found.ordinary_share)
            )
    return {
        kind: {horizon: compare_with_ordinary(moves.get((kind, horizon), [])) for horizon in HORIZONS}
        for kind in VolumeKind
    }


def _share(value: float | None) -> str:
    return "n/a" if value is None else f"{value:.1%}"


def _test_table(compared: dict[VolumeKind, dict[int, Comparison]]) -> list[str]:
    lines = [
        "Share of cases that moved 2x the stock's typical move or more, against the same stocks'",
        "ordinary share, with a 95% interval of the difference resampled by day. A kind passes when",
        "the whole interval is above zero at one horizon or more.",
    ]
    passed = {}
    for kind, horizons in compared.items():
        lines += ["", KIND_NAMES[kind], f"  {'':<5}{'cases':>7}{'2x+':>8}{'ordinary':>10}{'difference, 95%':>24}"]
        for horizon, found in horizons.items():
            interval = (
                "n/a"
                if found.low is None or found.high is None
                else f"{found.low * 100:+.1f} to {found.high * 100:+.1f} pts"
            )
            verdict = "too few cases" if found.too_few_cases else "above" if found.passed else "not above"
            lines.append(
                f"  {f'{horizon}d':<5}{found.cases:>7}{_share(found.share):>8}{_share(found.ordinary):>10}"
                f"{interval:>24}  {verdict}"
            )
        passed[kind] = any(found.passed for found in horizons.values())
        lines.append(f"  {KIND_NAMES[kind]}: {'PASS' if passed[kind] else 'FAIL'}")
    if not any(passed.values()):
        lines += ["", "Both kinds fail: turn posting off until the numbers are decided on."]
    elif not passed[VolumeKind.VOLUME_ONLY]:
        lines += ["", "Volume only fails: withhold it, and only price moves post."]
    return lines


async def launch_report(
    session_factory: async_sessionmaker[AsyncSession],
    calendar: TradingCalendar,
    clock: Clock,
    settings: VolumeSurgeSettings,
    curve: Sequence[tuple[float, float]],
    *,
    hits_only: bool = False,
) -> str:
    now = clock.now()
    replayed = await replay(session_factory, calendar, settings, curve, now)
    if not replayed.sessions:
        return "No intraday readings are stored; run the backfill first."
    minutes = settings.start // timedelta(minutes=1)
    lines = [
        f"Volume surge launch test, rule version {RULE_VERSION}",
        f"{len(replayed.sessions)} sessions with readings, {replayed.sessions[0]} to {replayed.sessions[-1]}",
        f"Price at least ${settings.floors.min_price:,.2f}, normal dollar volume at least "
        f"${settings.floors.min_dollar_volume:,.0f}, judged from {minutes} minutes after the open",
        "",
        "HITS",
        *_multiples_table(replayed, settings.start),
        "",
        *await _starts_table(session_factory, replayed),
    ]
    if not hits_only:
        compared = await compare_kinds(session_factory, calendar, now, replayed, settings.start)
        lines += ["", "LAUNCH TEST", *_test_table(compared)]
    return "\n".join(lines)


async def _run(variables: Variables, hits_only: bool) -> str:
    engine = build_engine(variables.rs_db_url)
    try:
        return await launch_report(
            build_session_factory(engine.execution_options(postgresql_readonly=True)),
            ExchangeCalendar(),
            SystemClock(),
            VolumeSurgeSettings(),
            VOLUME_CURVE,
            hits_only=hits_only,
        )
    finally:
        await engine.dispose()


def main(argv: Sequence[str] | None = None) -> int:
    """Exit 0 with the report printed, 1 without a volume curve, 2 on bad configuration."""
    parser = argparse.ArgumentParser(prog="volume_launch_test", description=(__doc__ or "").split("\n")[0])
    parser.add_argument("--hits-only", action="store_true", help="stop before any Outcome is read")
    arguments = parser.parse_args(argv)
    try:
        variables = Variables()
    except ValidationError as exc:
        print(f"bad configuration: {', '.join(str(e['loc'][0]).upper() for e in exc.errors())}", file=sys.stderr)
        return 2
    if not VOLUME_CURVE:
        print("No volume curve is stored yet, so the rule cannot be replayed; run the volume probe.", file=sys.stderr)
        return 1
    print(asyncio.run(_run(variables, arguments.hits_only)))
    return 0


if __name__ == "__main__":
    sys.exit(main())
