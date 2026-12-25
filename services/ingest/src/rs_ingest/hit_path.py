"""What happens to a Trigger's hits: score them, decide each with the selector and store
it as a candidate, a posted one with its Alert, a reply with a small payload saying
what escalated. A Trigger supplies only its hits, its `Scorer` and its `AlertParts`.

A candidate and its Alert commit in one transaction, and a hit that already has a
candidate is skipped, so a rerun finishes the work and never duplicates it.

Every Trigger's hits are decided and written in turn: from reading what the day holds to
storing the last verdict, one Trigger holds the selection lock, so two judging at the same
moment cannot both take the last of the budget.

A hit its Trigger does not post is scored and stored the same way, withheld.
"""

import asyncio
import logging
from collections.abc import AsyncIterator, Sequence
from contextlib import asynccontextmanager
from dataclasses import dataclass
from datetime import date, datetime
from typing import Any, Protocol

from pydantic import BaseModel
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from rs_analysis.strength import ReferenceUnavailable
from rs_domain import (
    Alert,
    Candidate,
    Clock,
    EscalationPayload,
    PopularityFigures,
    Verdict,
    VolumeSurgeFigures,
    eastern_day,
)
from rs_ingest.alert_writer import AlertWriter
from rs_ingest.posting import Posting
from rs_ingest.scoring import Scored, Scorer
from rs_ingest.selector import (
    DayState,
    Escalation,
    Hit,
    StockDay,
    announce,
    escalation,
    select,
)
from rs_persistence import AlertRepository, CandidateRepository

logger = logging.getLogger(__name__)

# Alerts being written at once; each already fans its facts out in parallel.
WRITE_CONCURRENCY = 4


@dataclass(frozen=True)
class AlertContent:
    """What a Trigger puts on a posted hit's Alert: its payload, and the quote behind
    its price (both None when no quote was obtained)."""

    payload: BaseModel
    alert_price: float | None
    quote_time: datetime | None


class AlertParts[H: Hit](Protocol):
    """A Trigger's own parts of what is stored."""

    @property
    def trigger(self) -> str:
        """The name stored on its candidates and Alerts."""
        ...

    def inputs(self, hit: H) -> dict[str, Any]:
        """The numbers the rule saw, JSON-safe; the sub-rules that fired are added to them."""
        ...

    def figures(self, hit: H) -> PopularityFigures | VolumeSurgeFigures | None:
        """What a reply says of the hit, None when it has nothing to add."""
        ...

    async def alert_content(self, hit: H) -> AlertContent:
        """Gather what a posted hit's Alert says."""
        ...


@dataclass(frozen=True)
class Decision[H: Hit]:
    """A hit, its score and the selector's verdict on it; `escalation` says what a
    reply adds."""

    event: H
    scored: Scored
    verdict: Verdict
    decided_at: datetime
    escalation: Escalation | None = None


class HitPath[H: Hit]:
    def __init__(
        self,
        *,
        session_factory: async_sessionmaker[AsyncSession],
        clock: Clock,
        writer: AlertWriter,
        scorer: Scorer[H],
    ) -> None:
        self._session_factory = session_factory
        self._clock = clock
        self._writer = writer
        self._scorer = scorer

    @asynccontextmanager
    async def decide(
        self, events: Sequence[H], trigger: str, posting: Posting
    ) -> AsyncIterator[tuple[list[Decision[H]], ReferenceUnavailable | None]]:
        """The selector's verdict for each hit of `trigger` under the run's `posting`, to be
        written inside the block: no other Trigger is decided until it ends. Hits go oldest boundary first and, within
        a boundary, strongest first, so a budget that runs out goes to the strongest
        and not to the alphabet; each hit sees what the hits before it would announce.
        With no reference to rank against, every hit is unranked (so below the bar) and
        the reason is returned for the caller to fail on once the hits are stored."""
        if not events:
            yield [], None
            return
        # Scored before the turn: replaying the history can take a minute.
        ranked, unranked = await self._rank(events, posting.bar_target)
        async with self._session_factory() as turn:
            repo = CandidateRepository(turn)
            # Hits that are all withheld change nothing another Trigger decides on.
            if any(posting.posts(event) for event in events):
                await repo.take_turn()
            yield await self._select(ranked, trigger, repo, posting), unranked

    async def _rank(self, events: Sequence[H], bar_target: int) -> tuple[list[tuple[H, Scored]], ReferenceUnavailable | None]:
        unranked = None
        try:
            scored = await self._scorer.score(events, bar_target=bar_target)
        except ReferenceUnavailable as exc:
            unranked = exc
            raw_scores = exc.raw_scores or [None] * len(events)
            scored = [Scored(raw_score=raw, strength=None, bar=None) for raw in raw_scores]
        ranked = sorted(
            zip(events, scored, strict=True),
            key=lambda pair: (pair[0].polled_at, -(pair[1].strength or 0.0), pair[0].ticker),
        )
        return ranked, unranked

    async def _select(
        self,
        ranked: Sequence[tuple[H, Scored]],
        trigger: str,
        repo: CandidateRepository,
        posting: Posting,
    ) -> list[Decision[H]]:
        budget_used: dict[date, int] = {}
        trigger_used: dict[date, int] = {}
        stocks: dict[tuple[date, str], StockDay] = {}
        for day in {eastern_day(event.polled_at) for event, _ in ranked}:
            announced = await repo.list_announced(day)
            posted = [c.trigger for c in announced if c.verdict is Verdict.POSTED]
            budget_used[day] = len(posted)
            trigger_used[day] = posted.count(trigger)
            for candidate in announced:
                key = (day, candidate.symbol)
                stocks[key] = announce(
                    stocks.get(key),
                    candidate.trigger,
                    candidate.inputs.get("fired", []),
                    candidate.strength,
                    reply=candidate.verdict is Verdict.REPLY,
                )

        decisions = []
        for event, score in ranked:
            day = eastern_day(event.polled_at)
            stock = stocks.get((day, event.ticker))
            now = self._clock.now()
            verdict = (
                Verdict.WITHHELD
                if not posting.posts(event)
                else select(
                    event,
                    trigger=trigger,
                    strength=score.strength,
                    bar=score.bar,
                    day=DayState(
                        alerts_posted=budget_used[day], stock=stock, trigger_posted=trigger_used[day]
                    ),
                    decided_at=now,
                    budget=posting.budget,
                )
            )
            if verdict is Verdict.POSTED:
                budget_used[day] += 1
                trigger_used[day] += 1
            if verdict in (Verdict.POSTED, Verdict.REPLY):
                stocks[(day, event.ticker)] = announce(
                    stock, trigger, event.fired, score.strength, reply=verdict is Verdict.REPLY
                )
            decisions.append(
                Decision(
                    event=event,
                    scored=score,
                    verdict=verdict,
                    decided_at=now,
                    escalation=None if verdict is not Verdict.REPLY or stock is None
                    else escalation(event, trigger, score.strength, stock),
                )
            )
        return decisions

    async def write(self, decisions: Sequence[Decision[H]], parts: AlertParts[H], current: datetime) -> None:
        """Store every decision, `current` being the poll now running. A stock's hits go
        in order and stop at its first failure: a later hit was decided on the assumption
        that the earlier one is stored, so it waits for the next run to be decided again."""
        gate = asyncio.Semaphore(WRITE_CONCURRENCY)
        by_symbol: dict[str, list[Decision[H]]] = {}
        for decision in decisions:
            by_symbol.setdefault(decision.event.ticker, []).append(decision)

        async def one_stock(chain: list[Decision[H]]) -> None:
            async with gate:
                for decision in chain:
                    await self._write_one(decision, parts, current)

        results = await asyncio.gather(*(one_stock(chain) for chain in by_symbol.values()), return_exceptions=True)
        failures = [r for r in results if isinstance(r, Exception)]
        if failures:
            raise ExceptionGroup(f"{len(failures)} of {len(by_symbol)} stock(s) had a hit not stored", failures)

    async def _write_one(self, decision: Decision[H], parts: AlertParts[H], current: datetime) -> None:
        event = decision.event
        fired = [str(rule) for rule in event.fired]
        candidate = Candidate(
            trigger=parts.trigger,
            rule_version=event.rule_version,
            symbol=event.ticker,
            hit_at=event.polled_at,
            inputs={"fired": fired, **parts.inputs(event)},
            verdict=decision.verdict,
            decided_at=decision.decided_at,
            raw_score=decision.scored.raw_score,
            strength=decision.scored.strength,
        )
        alert = None
        if decision.verdict is Verdict.REPLY:
            alert = await self._reply(decision, parts)
        elif decision.verdict is Verdict.POSTED:
            content = await parts.alert_content(event)
            alert = Alert(
                symbol=event.ticker,
                trigger=parts.trigger,
                triggered_at=event.polled_at,
                payload=content.payload.model_dump(mode="json"),
                rule_version=event.rule_version,
                alert_price=content.alert_price,
                quote_time=content.quote_time,
            )
        stored = await self._writer.write(candidate, alert)
        key = f"{event.ticker} at {event.polled_at.isoformat()}"
        if stored is None:
            logger.info("%s hit %s was already stored", parts.trigger, key)
        elif stored.alert_id is None:
            logger.info(
                "%s hit %s stored as candidate %d (%s)",
                parts.trigger, key, stored.candidate_id, decision.verdict.value,
            )
        else:
            late = f" late for boundary {event.polled_at.isoformat()}" if event.polled_at < current else ""
            what = "reply" if decision.verdict is Verdict.REPLY else "alert"
            logger.info(
                "%s %s %d stored%s for %s (%s)",
                parts.trigger, what, stored.alert_id, late, event.ticker, fired,
            )

    async def _reply(self, decision: Decision[H], parts: AlertParts[H]) -> Alert:
        """The reply row for an escalation, continuing the stock's Alert of that Eastern day."""
        event, found = decision.event, decision.escalation
        assert found is not None  # the selector only replies to an escalation
        async with self._session_factory() as session:
            parent = await AlertRepository(session).alert_id_of(eastern_day(event.polled_at), event.ticker)
        if parent is None:
            raise RuntimeError(f"{event.ticker} has no Alert on {eastern_day(event.polled_at)} to reply to")
        return Alert(
            symbol=event.ticker,
            trigger=parts.trigger,
            triggered_at=event.polled_at,
            payload=_reply_payload(decision, found, parts.figures(event)).model_dump(mode="json"),
            rule_version=event.rule_version,
            reply_to=parent,
        )


def _reply_payload[H: Hit](
    decision: Decision[H], found: Escalation, figures: PopularityFigures | VolumeSurgeFigures | None
) -> EscalationPayload:
    """What escalated; the strengths are set only when strength rose by the margin."""
    return EscalationPayload(
        polled_at=decision.event.polled_at,
        new_rules=tuple(str(rule) for rule in found.new_rules),
        strength_before=found.previous_strength if found.strength_up else None,
        strength_after=decision.scored.strength if found.strength_up else None,
        first_of_trigger=found.first_of_trigger,
        figures=figures,
    )
