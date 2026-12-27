"""The popularity poll: store one ApeWisdom snapshot per half-hour boundary, judge it
with the popularity-surge rule and hand the hits to `rs_ingest.hit_path`, which
scores, decides and stores them; this module supplies what of that is Popularity's
own: the rule's inputs and the Alert's payload and facts.

Every step is idempotent on the boundary: snapshots are first-write-wins, the
rule judges the *stored* rows (so a rerun sees what the first run saw), and a
hit that already has a candidate is skipped, so a rerun after a crash finishes
the work and never duplicates it.
"""

import logging
from collections.abc import Callable, Sequence
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from typing import Any, Protocol

from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from rs_analysis.popularity_surge import SurgeEvent, evaluate_latest
from rs_domain import (
    POPULARITY_POLL_MINUTES,
    POPULARITY_SURGE,
    Clock,
    PopularityFigures,
    PopularityOrigin,
    PopularitySnapshot,
    PopularitySurgePayload,
    SurgeFacts,
    Verdict,
)
from rs_ingest.alert_writer import AlertWriter
from rs_ingest.hit_path import AlertContent, HitPath
from rs_ingest.posting import read_posting
from rs_ingest.scoring import Scorer
from rs_ingest.surge_facts import SurgeFactsGatherer
from rs_persistence import CandidateRepository, PopularityRepository
from rs_sources import ApeWisdomRow

logger = logging.getLogger(__name__)

POLL_MINUTES = POPULARITY_POLL_MINUTES
POLL_INTERVAL = timedelta(minutes=POLL_MINUTES)


class PopularitySource(Protocol):
    """The listing; a failed or empty fetch raises, so the daemon logs and counts it."""

    async def fetch_all(self) -> list[ApeWisdomRow]: ...


# A fresh gatherer per run: its dead-token memory must not outlive the run.
GathererFactory = Callable[[], SurgeFactsGatherer]


def poll_boundary(moment: datetime) -> datetime:
    """The UTC :00/:30 boundary at or before `moment`."""
    moment = moment.astimezone(UTC)
    return moment.replace(minute=moment.minute - moment.minute % POLL_MINUTES, second=0, microsecond=0)


@dataclass(frozen=True)
class PopularityAlertParts:
    """Popularity surge's parts of what is stored, for one poll run."""

    gatherer: SurgeFactsGatherer
    clock: Clock
    trigger = POPULARITY_SURGE

    def inputs(self, hit: SurgeEvent) -> dict[str, Any]:
        return hit.inputs.model_dump(mode="json")

    def figures(self, hit: SurgeEvent) -> PopularityFigures:
        inputs = hit.inputs
        return PopularityFigures(
            rank=inputs.rank,
            mentions=inputs.mentions,
            rank_24h_ago=inputs.rank_24h_ago,
            mentions_24h_ago=inputs.mentions_24h_ago,
        )

    async def alert_content(self, hit: SurgeEvent) -> AlertContent:
        gathered = await self.gatherer.gather(hit.ticker, self.clock.now())
        return AlertContent(
            payload=_payload(hit, gathered.facts),
            alert_price=gathered.alert_price,
            quote_time=gathered.quote_time,
        )


class PopularityPoll:
    def __init__(
        self,
        *,
        source: PopularitySource,
        session_factory: async_sessionmaker[AsyncSession],
        clock: Clock,
        writer: AlertWriter,
        gatherer: GathererFactory,
        scorer: Scorer[SurgeEvent],
    ) -> None:
        self._source = source
        self._session_factory = session_factory
        self._clock = clock
        self._new_gatherer = gatherer
        self._hit_path = HitPath(session_factory=session_factory, clock=clock, writer=writer, scorer=scorer)

    async def run(self) -> None:
        fetched_at = self._clock.now()
        polled_at = poll_boundary(fetched_at)
        rows = await self._source.fetch_all()
        inserted = await self._store(rows, polled_at, fetched_at)
        # Read after the snapshot is stored: should it fail, the next poll still judges this one.
        posting = await read_posting(self._session_factory, POPULARITY_SURGE)
        events = await self._detect(polled_at)
        async with self._hit_path.decide(events, POPULARITY_SURGE, posting) as (decisions, unranked):
            logger.info(
                "popularity poll %s: %d rows fetched, %d stored, %d new surge hit(s), %d posted, %d repl(ies), %d withheld",
                polled_at.isoformat(), len(rows), inserted, len(decisions),
                sum(d.verdict is Verdict.POSTED for d in decisions),
                sum(d.verdict is Verdict.REPLY for d in decisions),
                sum(d.verdict is Verdict.WITHHELD for d in decisions),
            )
            await self._hit_path.write(
                decisions, PopularityAlertParts(self._new_gatherer(), self._clock), polled_at
            )
        if unranked is not None:
            # Every hit is recorded, none posted; failing the poll is what tells the operator.
            raise unranked

    async def _store(self, rows: Sequence[ApeWisdomRow], polled_at: datetime, fetched_at: datetime) -> int:
        snapshots = [
            PopularitySnapshot(
                polled_at=polled_at,
                ticker=row.ticker,
                rank=row.rank,
                mentions=row.mentions,
                upvotes=row.upvotes,
                rank_24h_ago=row.rank_24h_ago,
                mentions_24h_ago=row.mentions_24h_ago,
                fetched_at=fetched_at,
                origin=PopularityOrigin.LIVE,
            )
            for row in rows
        ]
        async with self._session_factory() as session:
            inserted = await PopularityRepository(session).insert_many(snapshots)
            await session.commit()
        return inserted

    async def _detect(self, polled_at: datetime) -> list[SurgeEvent]:
        """Hits at this boundary and the one before it that no candidate records yet,
        judged against the stored snapshots, oldest first. The earlier boundary
        catches up a hit whose write failed or whose run was cut short."""
        earlier = polled_at - POLL_INTERVAL
        async with self._session_factory() as session:
            snapshots = await PopularityRepository(session).list_between(earlier, polled_at + POLL_INTERVAL)
            decided = await CandidateRepository(session).list_window(POPULARITY_SURGE, earlier, polled_at + POLL_INTERVAL)
        known = {(c.rule_version, c.symbol, c.hit_at) for c in decided}

        # Imported history is never caught up: only a live poll can have missed its hit.
        judged = [
            s for s in snapshots
            if s.polled_at == polled_at or (s.polled_at == earlier and s.origin == PopularityOrigin.LIVE)
        ]
        hits = (evaluate_latest(snapshot) for snapshot in judged)
        found = [e for e in hits if e is not None and (e.rule_version, e.ticker, e.polled_at) not in known]
        return sorted(found, key=lambda e: (e.polled_at, e.ticker))


def _payload(event: SurgeEvent, facts: SurgeFacts) -> PopularitySurgePayload:
    inputs = event.inputs
    return PopularitySurgePayload(
        rule_version=event.rule_version,
        polled_at=event.polled_at,
        fired=tuple(rule.value for rule in event.fired),
        rank=inputs.rank,
        mentions=inputs.mentions,
        rank_24h_ago=inputs.rank_24h_ago,
        mentions_24h_ago=inputs.mentions_24h_ago,
        rank_gain=inputs.rank_gain,
        mention_ratio=inputs.mention_ratio,
        mention_multiplier=inputs.mention_multiplier,
        mention_min_prior=inputs.mention_min_prior,
        facts=facts,
    )
