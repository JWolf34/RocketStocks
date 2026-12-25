"""Scoring a hit: its raw score, its strength and the bar it is judged against.

The reference a strength ranks against is the Trigger's own hits over the 30
Eastern days before the hit's day, found by replaying its rule over stored history
rather than read from the candidate table. That table holds only what the live poll
saw (about a day at launch), has holes wherever ingest was down and mixes rule
versions, so a reference built from it would change with the outages and releases
of the past month; a replay of the current rule over every stored reading is the
same on any day it is computed and covers backfilled history from the first day.

`ReferenceScorer` does this for any Trigger, from the history the Trigger supplies.
A day's scores and a day's reference must never change once the day is over, so
each is computed once per process: a day's reference is the 30 cached days before
it, and a new Eastern day costs one more day's replay.

Popularity's history (`PopularityHistory`): a stock absent from the listing at a
polled boundary counts there as zero mentions at the bottom rank, so a newcomer has
a Baseline (see rs_analysis.popularity_score), and every score is of a hit against
its stock's Baseline as of the start of the hit's Eastern day.
"""

import asyncio
import logging
from collections.abc import Sequence
from dataclasses import dataclass
from datetime import date, datetime, timedelta
from typing import Protocol

from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from rs_analysis.popularity_score import (
    BASELINE_DAYS,
    Baseline,
    baseline,
    baseline_window,
    raw_score,
    readings_over,
)
from rs_analysis.popularity_surge import MIN_MENTIONS, SurgeEvent, evaluate_latest
from rs_analysis.strength import (
    REFERENCE_DAYS,
    Reference,
    ReferenceUnavailable,
    ScoredHit,
    build_reference,
)
from rs_domain import eastern_day, eastern_day_start
from rs_ingest.selector import Hit
from rs_persistence import PopularityRepository

logger = logging.getLogger(__name__)

# A polled Eastern day is one the daemon was up for at least half of (of 48 boundaries).
MIN_POLLS_PER_DAY = 24


@dataclass(frozen=True)
class Scored:
    """A hit's raw score and strength (None when its stock has no Baseline) and the bar
    its day is judged against (None, with no strength, when there is no reference)."""

    raw_score: float | None
    strength: float | None
    bar: float | None


class Scorer[H: Hit](Protocol):
    async def score(self, events: Sequence[H], *, bar_target: int) -> list[Scored]: ...


class TriggerHistory[H: Hit](Protocol):
    """A Trigger's own part of scoring: its stored history and how far from normal a hit is."""

    @property
    def source(self) -> str:
        """What the history is of, named when there is too little of it to rank against."""
        ...

    async def raw_scores(self, hits: Sequence[H]) -> list[float | None]:
        """Each hit's distance from its stock's own normal, None for a stock with none."""
        ...

    async def replay(self, day: date) -> tuple[bool, list[ScoredHit]]:
        """Whether the Eastern `day` was observed enough to count, and every hit the rule
        makes over its stored history that has a raw score."""
        ...

    def prune(self, oldest: date) -> None:
        """Forget what no hit or reference day from `oldest` on can use."""
        ...


class ReferenceScorer[H: Hit]:
    """Scores one Trigger's hits against references replayed from its history, caching
    each Eastern day's replay, and its reference for each bar target asked."""

    def __init__(self, history: TriggerHistory[H], *, keep_raw_scores: bool = False) -> None:
        self._history = history
        self._keep_raw_scores = keep_raw_scores
        self._lock = asyncio.Lock()
        self._replayed: dict[date, tuple[bool, list[ScoredHit]]] = {}
        self._references: dict[tuple[date, int], Reference] = {}

    async def score(self, events: Sequence[H], *, bar_target: int) -> list[Scored]:
        """One Scored per event, in order, the bar set for `bar_target` stocks on a typical
        day. Raises ReferenceUnavailable when the stored
        history is too thin to rank against, with the raw scores on it if they are kept."""
        async with self._lock:
            days = [eastern_day(event.polled_at) for event in events]
            raw_scores = await self._history.raw_scores(events)
            scored = []
            try:
                for day, score in zip(days, raw_scores, strict=True):
                    reference = await self._reference(day, bar_target)
                    strength = None if score is None else reference.strength(score)
                    scored.append(Scored(raw_score=score, strength=strength, bar=reference.bar))
            except ReferenceUnavailable as exc:
                if self._keep_raw_scores:
                    exc.raw_scores = raw_scores
                raise
            finally:
                # With nothing to rank against too: a Trigger can stay that way for days.
                if days:
                    self._prune(max(days))
            return scored

    async def _reference(self, day: date, bar_target: int) -> Reference:
        """The reference for hits of `day`: the Trigger's hits of the 30 days before it."""
        if (day, bar_target) not in self._references:
            window = [day - timedelta(days=back) for back in range(REFERENCE_DAYS, 0, -1)]
            hits: list[ScoredHit] = []
            observed: list[date] = []
            for past in window:
                if past not in self._replayed:
                    self._replayed[past] = await self._history.replay(past)
                was_observed, past_hits = self._replayed[past]
                hits.extend(past_hits)
                if was_observed:
                    observed.append(past)
            reference = build_reference(hits, observed, bar_target, source=self._history.source)
            logger.info(
                "%s reference for %s: %d hit(s) over %d polled day(s), bar %.3f (score %.2f)",
                self._history.source, day, len(hits), len(observed), reference.bar, reference.bar_score,
            )
            self._references[(day, bar_target)] = reference
        return self._references[(day, bar_target)]

    def _prune(self, newest: date) -> None:
        """Forget what no reference of `newest` or a later day can use."""
        oldest = newest - timedelta(days=REFERENCE_DAYS + 1)
        self._replayed = {day: value for day, value in self._replayed.items() if day >= oldest}
        self._references = {key: value for key, value in self._references.items() if key[0] >= oldest}
        self._history.prune(oldest)


class PopularityHistory:
    """Popularity surge's history, caching each stock's Baseline and each day's bottom ranks."""

    source = "Popularity"

    def __init__(self, session_factory: async_sessionmaker[AsyncSession]) -> None:
        self._session_factory = session_factory
        self._baselines: dict[tuple[date, str], Baseline | None] = {}
        self._bottoms: dict[date, dict[datetime, int]] = {}

    async def raw_scores(self, hits: Sequence[SurgeEvent]) -> list[float | None]:
        by_day: dict[date, set[str]] = {}
        for event in hits:
            by_day.setdefault(eastern_day(event.polled_at), set()).add(event.ticker)
        baselines = {day: await self._baselines_for(day, tickers) for day, tickers in by_day.items()}
        return [_score(event, baselines[eastern_day(event.polled_at)][event.ticker]) for event in hits]

    async def _baselines_for(self, day: date, tickers: set[str]) -> dict[str, Baseline | None]:
        """The Baselines of `tickers` as of the start of `day`."""
        missing = {ticker for ticker in tickers if (day, ticker) not in self._baselines}
        if missing:
            bottoms = await self._window_bottoms(day)
            async with self._session_factory() as session:
                present = await PopularityRepository(session).readings(missing, *baseline_window(day))
            for ticker in missing:
                self._baselines[(day, ticker)] = baseline(readings_over(bottoms, present.get(ticker, {})))
        return {ticker: self._baselines[(day, ticker)] for ticker in tickers}

    async def _window_bottoms(self, day: date) -> dict[datetime, int]:
        """Every polled boundary of the Baseline window before `day`, with its bottom rank."""
        window: dict[datetime, int] = {}
        async with self._session_factory() as session:
            repo = PopularityRepository(session)
            for past in (day - timedelta(days=back) for back in range(BASELINE_DAYS, 0, -1)):
                if past not in self._bottoms:
                    self._bottoms[past] = await repo.bottom_ranks(
                        eastern_day_start(past), eastern_day_start(past + timedelta(days=1))
                    )
                window.update(self._bottoms[past])
        return window

    async def replay(self, day: date) -> tuple[bool, list[ScoredHit]]:
        """Whether the daemon polled the Eastern `day`, and every hit the rule makes over
        its stored readings, scored."""
        start, end = eastern_day_start(day), eastern_day_start(day + timedelta(days=1))
        async with self._session_factory() as session:
            repo = PopularityRepository(session)
            polls = await repo.count_polls(start, end)
            # The rule ignores a reading under MIN_MENTIONS, so it is not loaded.
            snapshots = await repo.list_between(start, end, min_mentions=MIN_MENTIONS)
        events = [event for event in map(evaluate_latest, snapshots) if event is not None]
        baselines = await self._baselines_for(day, {event.ticker for event in events})
        hits = [
            ScoredHit(day=day, symbol=event.ticker, score=score)
            for event in events
            if (score := _score(event, baselines[event.ticker])) is not None
        ]
        return polls >= MIN_POLLS_PER_DAY, hits

    def prune(self, oldest: date) -> None:
        self._baselines = {key: value for key, value in self._baselines.items() if key[0] >= oldest}
        self._bottoms = {day: value for day, value in self._bottoms.items() if day >= oldest - timedelta(days=BASELINE_DAYS)}


def _score(event: SurgeEvent, stock: Baseline | None) -> float | None:
    return None if stock is None else raw_score(event.inputs.rank, event.inputs.mentions, stock)


class PopularityScorer(ReferenceScorer[SurgeEvent]):
    """Scores Popularity surge's hits against the stored Popularity."""

    def __init__(self, session_factory: async_sessionmaker[AsyncSession]) -> None:
        super().__init__(PopularityHistory(session_factory))
