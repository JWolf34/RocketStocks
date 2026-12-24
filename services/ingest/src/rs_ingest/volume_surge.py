"""The volume_surge job: after each intraday poll, judge its readings by the Volume surge rule
and hand the hits to `rs_ingest.hit_path`, which scores and stores them; this module supplies
what of that is Volume surge's own: the rule's inputs from the stored readings, daily bars and
Universe, and the history a hit is ranked against.

Live judging and the replay judge volume in one place (`VolumeDetector._unusual`), so a replay
over stored readings makes the hits the live poll made; price is added to a live hit only and
takes no part in its score. Live judging reads live readings only: a backfilled
reading never leads to an Alert. A session's marks are judged once per process; after a restart
they are judged again and the hits already stored are skipped.

A posted hit's Alert says what the reading that fired said; only the next earnings date is
gathered for it. With posting off every hit is stored withheld, and with volume-only posting
off so is each hit without a price move.
"""

import asyncio
import logging
from collections.abc import Callable, Collection, Mapping, Sequence
from dataclasses import dataclass
from datetime import date, datetime, timedelta
from itertools import batched
from typing import Any

from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from rs_analysis.company_shares import is_company_share
from rs_analysis.intraday import VOLUME_CURVE, session_elapsed, share_traded
from rs_analysis.price import LOOKBACK
from rs_analysis.strength import REFERENCE_DAYS, ScoredHit
from rs_analysis.volume_surge import (
    VOLUME_MULTIPLE,
    Floors,
    SubRule,
    VolumeHit,
    VolumeNormal,
    typical_moves,
    unusual_volume,
    volume_normals,
    with_price_move,
)
from rs_domain import (
    BENCHMARK,
    VOLUME_SURGE,
    Clock,
    IntradayReading,
    ReadingOrigin,
    StoredDailyBar,
    TradingCalendar,
    Verdict,
    VolumeSurgeFigures,
    VolumeSurgePayload,
    eastern_day,
    eastern_day_start,
    previous_session,
    session_marks,
)
from rs_ingest.alert_writer import AlertWriter
from rs_ingest.hit_path import AlertContent, HitPath
from rs_ingest.scoring import ReferenceScorer
from rs_ingest.selector import SHARED_BAR_TARGET, SHARED_BUDGET
from rs_ingest.settings import VolumeSurgeVariables
from rs_ingest.surge_facts import SurgeFactsGatherer
from rs_observability import HealthTracker
from rs_persistence import (
    CandidateRepository,
    DailyBarRepository,
    IntradayRepository,
    UniverseRepository,
)

logger = logging.getLogger(__name__)

# Stocks whose daily bars are read and measured at a time. Rows become objects on the event
# loop, so the batch of the typical move, read over far more sessions, is smaller.
BARS_BATCH = 500
TYPICAL_BATCH = 100
# Calendar days of bars before a session that hold the sessions its normal volume is made of,
# with room for weekends and holidays.
NORMAL_LOOKBACK = timedelta(days=120)
RANKING_SUBJECT = "Volume surge ranking"


@dataclass(frozen=True)
class VolumeSurgeSettings:
    floors: Floors = Floors()
    # Judging begins this long after the open.
    start: timedelta = timedelta(minutes=30)
    posting: bool = False
    # Whether a hit without a price move may post, while posting is on.
    volume_only_posting: bool = True

    def posts(self, hit: VolumeHit) -> bool:
        return self.posting and (self.volume_only_posting or SubRule.PRICE_MOVE in hit.fired)

    @classmethod
    def of(cls, variables: VolumeSurgeVariables) -> "VolumeSurgeSettings":
        return cls(
            floors=Floors(variables.volume_surge_min_price, variables.volume_surge_min_dollar_volume),
            start=timedelta(minutes=variables.volume_surge_start_minutes),
            posting=variables.volume_surge_posting,
            volume_only_posting=variables.volume_surge_volume_only_posting,
        )


class VolumeDetector:
    """The rule over stored readings, keeping each session's normal volumes once built."""

    def __init__(
        self,
        session_factory: async_sessionmaker[AsyncSession],
        calendar: TradingCalendar,
        settings: VolumeSurgeSettings,
        curve: Sequence[tuple[float, float]],
    ) -> None:
        self._session_factory = session_factory
        self._calendar = calendar
        self._settings = settings
        self._curve = curve
        # Each session's normal volumes of the company shares that clear the dollar floor.
        self._normals: dict[date, dict[str, VolumeNormal]] = {}

    def marks(self, day: date) -> tuple[datetime, ...]:
        """The marks of `day` that are judged."""
        marks = session_marks(self._calendar, day)
        if not marks:
            return ()
        first = self._calendar.session_open(day) + self._settings.start
        return tuple(mark for mark in marks if mark >= first)

    async def hits(
        self, day: date, marks: Collection[datetime], *, origin: ReadingOrigin | None = None
    ) -> list[VolumeHit]:
        """Every hit the rule makes on the stored readings at `marks` of the session `day`,
        oldest mark first."""
        return await self.hits_over({day: marks}, origin=origin)

    async def hits_over(
        self,
        marks: Mapping[date, Collection[datetime]],
        *,
        origin: ReadingOrigin | None = None,
        multiple: float = VOLUME_MULTIPLE,
        first_only: bool = False,
    ) -> list[VolumeHit]:
        """`hits` over several sessions, each given with its marks, reading the daily bars of
        the typical moves once for all of them. With `first_only`, only each stock's first hit
        of each session."""
        await self.build_normals([day for day, of_day in marks.items() if of_day])
        found = [
            pair for day in sorted(marks) for pair in await self._unusual(day, marks[day], origin, multiple)
        ]
        if not found:
            return []
        if first_only:
            firsts: dict[tuple[str, date], tuple[IntradayReading, VolumeHit]] = {}
            for reading, hit in sorted(found, key=lambda pair: pair[1].polled_at):
                firsts.setdefault((hit.ticker, eastern_day(hit.polled_at)), (reading, hit))
            found = list(firsts.values())
        hit_days: dict[str, set[date]] = {}
        for _, hit in found:
            hit_days.setdefault(hit.ticker, set()).add(eastern_day(hit.polled_at))
        days_hit = set().union(*hit_days.values())
        first, last = min(days_hit), max(days_hit)
        start, end = eastern_day_start(first), eastern_day_start(last + timedelta(days=1))
        symbols = sorted(hit_days)
        async with self._session_factory() as session:
            benchmark = {
                reading.polled_at: reading
                for reading in await IntradayRepository(session).readings_of(BENCHMARK, start, end)
                if origin is None or reading.origin == origin
            }
            bars = DailyBarRepository(session)
            since, until = first - LOOKBACK, last - timedelta(days=1)
            market = await bars.list_range(BENCHMARK, since, until)
            stocks: dict[str, list[StoredDailyBar]] = {}
            for batch in batched(symbols, TYPICAL_BATCH, strict=False):
                stocks |= await bars.list_many(batch, since, until)
        typical = await asyncio.to_thread(
            lambda: {
                symbol: typical_moves(stocks.get(symbol, []), market, hit_days[symbol]) for symbol in symbols
            }
        )
        hits = [
            with_price_move(
                hit,
                reading,
                benchmark.get(reading.polled_at),
                typical[hit.ticker].get(eastern_day(hit.polled_at)),
            )
            for reading, hit in found
        ]
        return sorted(hits, key=lambda hit: (hit.polled_at, hit.ticker))

    async def scored(self, day: date) -> list[ScoredHit]:
        """The hits of the session `day` as a reference ranks them: on volume, which alone
        makes the score."""
        found = await self._unusual(day, self.marks(day), None, VOLUME_MULTIPLE)
        return [ScoredHit(day=day, symbol=hit.ticker, score=hit.score) for _, hit in found]

    async def _unusual(
        self, day: date, marks: Collection[datetime], origin: ReadingOrigin | None, multiple: float
    ) -> list[tuple[IntradayReading, VolumeHit]]:
        if not marks:
            return []
        await self.build_normals([day])
        normals = self._normals[day]
        opens, closes = self._calendar.session_open(day), self._calendar.session_close(day)
        shares = {mark: share_traded(self._curve, session_elapsed(mark, opens, closes)) for mark in marks}
        async with self._session_factory() as session:
            readings = await IntradayRepository(session).readings_at_least(
                # A hair under, so rounding in the database never drops what the rule keeps.
                {symbol: multiple * normal.volume * (1 - 1e-9) for symbol, normal in normals.items()},
                shares,
                min_price=self._settings.floors.min_price,
                origin=origin,
            )
        judged = (
            (reading, unusual_volume(
                reading,
                normals[reading.symbol],
                share=shares[reading.polled_at],
                floors=self._settings.floors,
                multiple=multiple,
            ))
            for reading in readings
        )
        return [(reading, hit) for reading, hit in judged if hit is not None]

    async def build_normals(self, days: Collection[date]) -> None:
        """Build the normal volumes of those of `days` not built yet, from one read of the bars.
        A session's stocks are the Universe taken before it, the one its polls asked."""
        missing = sorted(day for day in days if day not in self._normals)
        if not missing:
            return
        since, until = missing[0] - NORMAL_LOOKBACK, missing[-1] - timedelta(days=1)
        async with self._session_factory() as session:
            companies = await self._companies(session, missing)
            previous = {day: previous_session(self._calendar, day) for day in missing}
            bars = DailyBarRepository(session)
            market = await bars.list_range(BENCHMARK, since, until)
            built: dict[date, dict[str, VolumeNormal]] = {day: {} for day in missing}
            symbols = sorted(set().union(*companies.values()))
            for batch in batched(symbols, BARS_BATCH, strict=False):
                stocks = await bars.list_many(batch, since, until)
                await asyncio.to_thread(self._measure, built, companies, previous, stocks, market)
        self._normals.update(built)

    def _measure(
        self,
        built: dict[date, dict[str, VolumeNormal]],
        companies: dict[date, set[str]],
        previous: dict[date, date],
        stocks: dict[str, list[StoredDailyBar]],
        market: Sequence[StoredDailyBar],
    ) -> None:
        for symbol, bars in stocks.items():
            listed = {day: previous[day] for day, symbols in companies.items() if symbol in symbols}
            for day, normal in volume_normals(bars, market, listed).items():
                if normal.dollar_volume >= self._settings.floors.min_dollar_volume:
                    built[day][symbol] = normal

    async def _companies(self, session: AsyncSession, days: Sequence[date]) -> dict[date, set[str]]:
        universe = UniverseRepository(session)
        taken: dict[date, set[str]] = {}
        companies: dict[date, set[str]] = {}
        for day in days:
            # A session older than the first snapshot has only the latest to go by.
            header = await universe.latest_header(before=day) or await universe.latest_header()
            if header is None:
                companies[day] = set()
                continue
            if header.snapshot_date not in taken:
                snapshot = await universe.snapshot(header.snapshot_date)
                assert snapshot is not None  # its header was just read
                taken[header.snapshot_date] = {
                    listing.symbol for listing in snapshot.listings if is_company_share(listing)
                }
            companies[day] = taken[header.snapshot_date]
        return companies

    def prune(self, oldest: date) -> None:
        self._normals = {day: value for day, value in self._normals.items() if day >= oldest}


class VolumeHistory:
    """Volume surge's history for `ReferenceScorer`: a replay of the rule over the stored
    readings, live and backfilled."""

    source = "Volume surge"

    def __init__(
        self,
        session_factory: async_sessionmaker[AsyncSession],
        calendar: TradingCalendar,
        clock: Clock,
        detector: VolumeDetector,
    ) -> None:
        self._session_factory = session_factory
        self._calendar = calendar
        self._clock = clock
        self._detector = detector

    async def raw_scores(self, hits: Sequence[VolumeHit]) -> list[float | None]:
        return [hit.score for hit in hits]

    async def replay(self, day: date) -> tuple[bool, list[ScoredHit]]:
        """Whether the Eastern `day` has readings that can be judged at half of its marks or
        more, and every hit the rule makes on them."""
        marks = session_marks(self._calendar, day)
        if not marks:
            return False, []
        start, end = eastern_day_start(day), eastern_day_start(day + timedelta(days=1))
        async with self._session_factory() as session:
            repository = IntradayRepository(session)
            if not await repository.has_judged_readings(start, end):
                return False, []
            # SPY is read at every mark that was polled or filled, so it says how whole the day is.
            # A day whose readings could not be scaled was not judged, so it is no day of no hits.
            read = [r for r in await repository.readings_of(BENCHMARK, start, end) if r.judged_volume is not None]
        # The days of a reference are asked oldest first: build them all from one read of the bars.
        last = min(day + timedelta(days=REFERENCE_DAYS), eastern_day(self._clock.now()))
        await self._detector.build_normals(self._calendar.sessions_in_range(day, last))
        return 2 * len(read) >= len(marks), await self._detector.scored(day)

    def prune(self, oldest: date) -> None:
        self._detector.prune(oldest)


@dataclass(frozen=True)
class VolumeSurgeParts:
    """Volume surge's parts of what is stored, for one run of the job."""

    gatherer: SurgeFactsGatherer
    clock: Clock
    trigger = VOLUME_SURGE

    def inputs(self, hit: VolumeHit) -> dict[str, Any]:
        return hit.inputs.model_dump(mode="json")

    def figures(self, hit: VolumeHit) -> VolumeSurgeFigures:
        inputs = hit.inputs
        return VolumeSurgeFigures(
            polled_at=hit.polled_at,
            fired=tuple(rule.value for rule in hit.fired),
            price=inputs.price,
            volume=inputs.volume,
            normal_by_time=inputs.normal_by_time,
            volume_multiple=inputs.volume_multiple,
            change=inputs.change,
            benchmark_change=inputs.benchmark_change,
            typical_move=inputs.typical_move,
            move_multiple=inputs.move_multiple,
            price_missing=None if inputs.price_missing is None else inputs.price_missing.value,
        )

    async def alert_content(self, hit: VolumeHit) -> AlertContent:
        earnings = await self.gatherer.next_earnings(hit.ticker, self.clock.now())
        return AlertContent(
            payload=VolumeSurgePayload(
                rule_version=hit.rule_version, figures=self.figures(hit), next_earnings=earnings
            ),
            alert_price=hit.inputs.price,
            quote_time=hit.inputs.quote_time,
        )


class VolumeSurgeJob:
    def __init__(
        self,
        *,
        session_factory: async_sessionmaker[AsyncSession],
        calendar: TradingCalendar,
        clock: Clock,
        health: HealthTracker,
        settings: VolumeSurgeSettings,
        gatherer: Callable[[], SurgeFactsGatherer],
        curve: Sequence[tuple[float, float]] = VOLUME_CURVE,
    ) -> None:
        self._session_factory = session_factory
        self._clock = clock
        self._health = health
        self._new_gatherer = gatherer
        self._curve = curve
        self._detector = VolumeDetector(session_factory, calendar, settings, curve)
        history = VolumeHistory(session_factory, calendar, clock, self._detector)
        self._hit_path = HitPath(
            session_factory=session_factory,
            clock=clock,
            writer=AlertWriter(session_factory),
            scorer=ReferenceScorer(history, bar_target=SHARED_BAR_TARGET, keep_raw_scores=True),
            budget=SHARED_BUDGET,
            posts=settings.posts,
        )
        # The marks judged, of the one session being judged.
        self._day: date | None = None
        self._judged: set[datetime] = set()
        self._told = False

    async def run(self) -> None:
        """Judge the polls of today's session stored since the last run."""
        self._tell_once()
        if not self._curve:
            return
        now = self._clock.now()
        day = eastern_day(now)
        if day != self._day:
            self._day, self._judged = day, set()
        due = [mark for mark in self._detector.marks(day) if mark <= now and mark not in self._judged]
        if not due:
            return
        async with self._session_factory() as session:
            polled = sorted(await IntradayRepository(session).polled_among(due))
        if not polled:
            return
        hits = await self._detector.hits(day, polled, origin=ReadingOrigin.LIVE)
        async with self._session_factory() as session:
            decided = await CandidateRepository(session).list_window(
                VOLUME_SURGE, polled[0], polled[-1] + timedelta(seconds=1)
            )
        known = {(c.rule_version, c.symbol, c.hit_at) for c in decided}
        new = [hit for hit in hits if (hit.rule_version, hit.ticker, hit.polled_at) not in known]
        async with self._hit_path.decide(new, VOLUME_SURGE) as (decisions, unranked):
            await self._hit_path.write(
                decisions, VolumeSurgeParts(self._new_gatherer(), self._clock), polled[-1]
            )
        self._judged.update(polled)
        logger.info(
            "volume surge: %d poll(s) through %s judged, %d new hit(s), %d posted, %d repl(ies), %d withheld%s",
            len(polled), polled[-1].isoformat(), len(new),
            sum(d.verdict is Verdict.POSTED for d in decisions),
            sum(d.verdict is Verdict.REPLY for d in decisions),
            sum(d.verdict is Verdict.WITHHELD for d in decisions),
            "" if unranked is None else ", unranked",
        )
        if unranked is not None:
            await self._health.report_failed(RANKING_SUBJECT, str(unranked))
        elif new:
            await self._health.report_ok(RANKING_SUBJECT)

    def _tell_once(self) -> None:
        """What of this process's setup keeps Volume surge from judging."""
        if self._told:
            return
        self._told = True
        if not self._curve:
            logger.warning("volume surge: no volume curve is stored yet, so no reading is judged")
