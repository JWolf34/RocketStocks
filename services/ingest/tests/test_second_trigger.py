"""The path every Trigger shares, run with a made-up second one against a real database:
from its hits through the reference, the selector and the writer to the stored verdicts,
and from those to its Outcomes and Track record. The Trigger supplies only its rule's
hits, its score history, its Alert's facts and its replay."""

from collections.abc import AsyncIterator
from dataclasses import dataclass
from datetime import UTC, date, datetime, timedelta

import pytest
from pydantic import BaseModel
from sqlalchemy import select

from rs_analysis.outcomes import HORIZONS
from rs_analysis.strength import ScoredHit
from rs_domain import EscalationPayload, PostingChoice, StoredDailyBar, Verdict
from rs_ingest.alert_writer import AlertWriter
from rs_ingest.hit_path import AlertContent, HitPath
from rs_ingest.measured_triggers import MeasuredTrigger
from rs_ingest.outcomes import refresh_outcomes
from rs_ingest.posting import Posting
from rs_ingest.scoring import ReferenceScorer
from rs_persistence import (
    AlertRepository,
    AlertRow,
    CandidateRow,
    DailyBarRepository,
    OutcomeRow,
    TrackRecordRow,
)
from rs_sources import ExchangeCalendar

TRIGGER = "made_up_surge"
VERSION = "7"
CALENDAR = ExchangeCalendar()
FIRST = datetime(2026, 9, 1, 14, 0, tzinfo=UTC)  # a Tuesday, 10:00 Eastern
SECOND = FIRST + timedelta(minutes=15)
NOW = datetime(2026, 10, 23, 22, 0, tzinfo=UTC)


@dataclass(frozen=True)
class MadeUpHit:
    ticker: str
    polled_at: datetime
    fired: tuple[str, ...]
    size: float
    rule_version: str = VERSION


class MadeUpHistory:
    """Every day before was observed and held five hits, scored 1 to 5."""

    source = "made-up readings"

    async def raw_scores(self, hits):
        return [hit.size for hit in hits]

    async def replay(self, day: date):
        return True, [ScoredHit(day=day, symbol=f"OLD{score}", score=float(score)) for score in range(1, 6)]

    def prune(self, oldest: date) -> None:
        pass


class MadeUpPayload(BaseModel):
    size: float


class MadeUpAlertParts:
    trigger = TRIGGER

    def inputs(self, hit: MadeUpHit):
        return {"size": hit.size}

    def figures(self, hit: MadeUpHit):
        return None

    async def alert_content(self, hit: MadeUpHit) -> AlertContent:
        return AlertContent(payload=MadeUpPayload(size=hit.size), alert_price=12.5, quote_time=hit.polled_at)


class FakeClock:
    def __init__(self, now: datetime) -> None:
        self.current = now

    def now(self) -> datetime:
        return self.current


POLLS = {
    FIRST: [MadeUpHit("BIG", FIRST, ("loud",), 9.0), MadeUpHit("SMALL", FIRST, ("loud",), 1.0)],
    SECOND: [MadeUpHit("BIG", SECOND, ("loud", "fast"), 9.0)],
}


async def replayed(session_factory, now: datetime) -> AsyncIterator[MadeUpHit]:
    for hits in POLLS.values():
        for hit in hits:
            yield hit


def bars(symbol: str, after_close: float) -> list[StoredDailyBar]:
    """A flat stock at 100 that closes at `after_close` from the session after the hits on."""
    made = []
    for day in CALENDAR.sessions_in_range(date(2026, 8, 1), NOW.date()):
        close = after_close if day > FIRST.date() else 100.0
        made.append(
            StoredDailyBar(
                symbol=symbol, session_date=day, open=100.0, high=max(100.0, close), low=min(100.0, close),
                close=close, volume=1000, fetched_at=NOW, adjusted=True,
            )
        )
    return made


async def test_a_second_triggers_hits_get_verdicts_alerts_and_a_track_record(session_factory, notices):
    clock = FakeClock(FIRST)
    path = HitPath(
        session_factory=session_factory,
        clock=clock,
        writer=AlertWriter(session_factory),
        scorer=ReferenceScorer(MadeUpHistory()),
    )
    # Sharing the budget, so the bar is set for 3 stocks a day.
    posting = Posting(PostingChoice.ON, shared=True)
    for polled_at, hits in POLLS.items():
        clock.current = polled_at + timedelta(seconds=20)
        async with path.decide(hits, TRIGGER, posting) as (decisions, unranked):
            assert unranked is None
            await path.write(decisions, MadeUpAlertParts(), polled_at)

    async with session_factory() as session:
        candidates = list(await session.scalars(select(CandidateRow).order_by(CandidateRow.hit_at, CandidateRow.symbol)))
        alert, reply = await session.scalars(select(AlertRow).order_by(AlertRow.id))
    assert [(c.trigger, c.rule_version, c.symbol, c.verdict) for c in candidates] == [
        (TRIGGER, VERSION, "BIG", Verdict.POSTED),
        (TRIGGER, VERSION, "SMALL", Verdict.BELOW_BAR),
        (TRIGGER, VERSION, "BIG", Verdict.REPLY),
    ]
    assert candidates[0].inputs == {"fired": ["loud"], "size": 9.0}
    assert (candidates[0].raw_score, candidates[0].strength) == (9.0, 1.0)
    assert (alert.trigger, alert.rule_version, alert.payload, alert.alert_price) == (TRIGGER, VERSION, {"size": 9.0}, 12.5)
    assert (reply.trigger, reply.reply_to) == (TRIGGER, alert.id)
    assert EscalationPayload.model_validate(reply.payload).new_rules == ("fast",)

    posted_at = FIRST + timedelta(minutes=2)
    async with session_factory() as session:
        await AlertRepository(session).mark_posted(alert.id, 1, posted_at)
        for symbol, after_close in (("SPY", 100.0), ("BIG", 110.0), ("SMALL", 100.0)):
            await DailyBarRepository(session).insert_many(bars(symbol, after_close))
        await session.commit()

    await refresh_outcomes(
        session_factory, CALENDAR, FakeClock(NOW), MeasuredTrigger(TRIGGER, VERSION, replayed)
    )

    async with session_factory() as session:
        outcomes = list(await session.scalars(select(OutcomeRow)))
        records = list(await session.scalars(select(TrackRecordRow).order_by(TrackRecordRow.horizon)))
    assert {(o.trigger, o.rule_version) for o in outcomes} == {(TRIGGER, VERSION)}
    assert {(o.symbol, o.case_at) for o in outcomes} == {("BIG", posted_at), ("SMALL", FIRST)}
    assert [(r.trigger, r.rule_version, r.horizon, r.cases, r.live_cases, r.outcomes) for r in records] == [
        (TRIGGER, VERSION, horizon, 2, 2, 2) for horizon in HORIZONS
    ]
    assert records[0].median_excess == pytest.approx(0.05)
