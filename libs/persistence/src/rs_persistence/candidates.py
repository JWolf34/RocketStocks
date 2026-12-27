"""candidate: every Trigger hit with the selector's verdict.

A candidate is decided once and never updated; its unique key (trigger, rule
version, stock, hit time) makes a rerun of a boundary a no-op.
"""

from datetime import UTC, date, datetime

from sqlalchemy import func, select, union
from sqlalchemy.dialects.postgresql import insert as pg_insert
from sqlalchemy.ext.asyncio import AsyncSession

from rs_domain import Candidate, Verdict
from rs_persistence.models import CandidateRow, OutcomeRow

# The advisory lock one Trigger holds while its hits are decided and written ("select").
_SELECTION_LOCK = 0x73656C656374


def candidate_from_row(row: CandidateRow) -> Candidate:
    return Candidate(
        trigger=row.trigger,
        rule_version=row.rule_version,
        symbol=row.symbol,
        hit_at=row.hit_at.astimezone(UTC),
        inputs=row.inputs,
        verdict=Verdict(row.verdict),
        decided_at=row.decided_at.astimezone(UTC),
        alert_id=row.alert_id,
        raw_score=row.raw_score,
        strength=row.strength,
    )


class CandidateRepository:
    """Caller owns the commit, so a candidate and the Alert it produced commit together."""

    def __init__(self, session: AsyncSession) -> None:
        self._session = session

    async def take_turn(self) -> None:
        """Wait until no other Trigger is deciding, then hold the turn until this session's
        transaction ends: what the day holds cannot change under a decision."""
        await self._session.execute(select(func.pg_advisory_xact_lock(_SELECTION_LOCK)))

    async def is_decided(self, candidate: Candidate) -> bool:
        """Whether this Trigger version already decided this stock's hit at this time."""
        return (
            await self._session.scalar(
                select(CandidateRow.id).where(
                    CandidateRow.trigger == candidate.trigger,
                    CandidateRow.rule_version == candidate.rule_version,
                    CandidateRow.symbol == candidate.symbol,
                    CandidateRow.hit_at == candidate.hit_at,
                )
            )
            is not None
        )

    async def insert(self, candidate: Candidate) -> int | None:
        """Store the candidate; returns its id, or None when this Trigger version
        already decided this stock's hit at this time (nothing is written then)."""
        return await self._session.scalar(
            pg_insert(CandidateRow)
            .values(
                trigger=candidate.trigger,
                rule_version=candidate.rule_version,
                symbol=candidate.symbol,
                hit_at=candidate.hit_at,
                inputs=candidate.inputs,
                verdict=candidate.verdict.value,
                decided_at=candidate.decided_at,
                alert_id=candidate.alert_id,
                raw_score=candidate.raw_score,
                strength=candidate.strength,
            )
            .on_conflict_do_nothing(
                index_elements=[
                    CandidateRow.trigger,
                    CandidateRow.rule_version,
                    CandidateRow.symbol,
                    CandidateRow.hit_at,
                ]
            )
            .returning(CandidateRow.id)
        )

    async def list_window(self, trigger: str, start: datetime, end: datetime) -> list[Candidate]:
        """One Trigger's candidates (every rule version) with hit_at in [start, end),
        oldest hit first."""
        rows = await self._session.scalars(
            select(CandidateRow)
            .where(
                CandidateRow.trigger == trigger,
                CandidateRow.hit_at >= start,
                CandidateRow.hit_at < end,
            )
            .order_by(CandidateRow.hit_at, CandidateRow.id)
        )
        return [candidate_from_row(row) for row in rows]

    async def first_hits_by_day(
        self, trigger: str, rule_version: str
    ) -> dict[tuple[str, date], tuple[datetime, tuple[str, ...]]]:
        """The earliest stored hit of one Trigger version for each stock and Eastern day:
        its time and the sub-rules that fired."""
        row = CandidateRow
        result = await self._session.execute(
            select(row.symbol, row.day, row.hit_at, row.inputs["fired"])
            .where(row.trigger == trigger, row.rule_version == rule_version)
            .distinct(row.symbol, row.day)
            .order_by(row.symbol, row.day, row.hit_at, row.id)
        )
        return {(symbol, day): (at.astimezone(UTC), tuple(fired or ())) for symbol, day, at, fired in result}

    async def posted_fired_by_day(self, trigger: str, rule_version: str) -> dict[tuple[str, date], tuple[str, ...]]:
        """The sub-rules that fired on the hit of one Trigger version that made each stock's
        Alert (not a reply), by stock and Eastern day."""
        row = CandidateRow
        result = await self._session.execute(
            select(row.symbol, row.day, row.inputs["fired"]).where(
                row.trigger == trigger, row.rule_version == rule_version, row.verdict == Verdict.POSTED.value
            )
        )
        return {(symbol, day): tuple(fired or ()) for symbol, day, fired in result}

    async def hit_symbols(self, trigger: str) -> set[str]:
        """Every stock with a stored candidate or a measured Outcome of the Trigger."""
        found = await self._session.scalars(
            union(
                select(CandidateRow.symbol).where(CandidateRow.trigger == trigger),
                select(OutcomeRow.symbol).where(OutcomeRow.trigger == trigger),
            )
        )
        return set(found)

    async def list_announced(self, day: date) -> list[Candidate]:
        """The candidates the Eastern `day` announced (posted Alerts and replies, any
        Trigger), in decision order."""
        rows = await self._session.scalars(
            select(CandidateRow)
            .where(CandidateRow.day == day, CandidateRow.verdict.in_((Verdict.POSTED.value, Verdict.REPLY.value)))
            .order_by(CandidateRow.hit_at, CandidateRow.id)
        )
        return [candidate_from_row(row) for row in rows]
