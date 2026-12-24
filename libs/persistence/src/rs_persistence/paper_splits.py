"""paper_split and paper_hold: the splits that correct accounts, and the stocks on hold while
one is suspected. Only ingest writes them."""

from collections.abc import Collection
from datetime import date, datetime
from decimal import Decimal

from sqlalchemy import select, text, update
from sqlalchemy.dialects.postgresql import insert as pg_insert
from sqlalchemy.ext.asyncio import AsyncSession

from rs_domain import PaperSplit, SplitHold
from rs_persistence.models import PaperHoldRow, PaperSplitRow


class PaperSplitRepository:
    """Caller owns the commit, and takes the accounts' lock before it writes."""

    def __init__(self, session: AsyncSession) -> None:
        self._session = session

    async def record(self, split: PaperSplit, recorded_at: datetime) -> bool:
        """Store a split; False when the stock's split of that day is already stored."""
        added = await self._session.scalar(
            pg_insert(PaperSplitRow)
            .values(**split.model_dump(), recorded_at=recorded_at)
            .on_conflict_do_nothing(index_elements=["symbol", "day"])
            .returning(PaperSplitRow.id)
        )
        return added is not None

    async def splits(self, symbols: Collection[str]) -> list[PaperSplit]:
        """The splits of `symbols`, in the order they took effect."""
        rows = await self._session.scalars(
            select(PaperSplitRow)
            .where(PaperSplitRow.symbol.in_(symbols))
            .order_by(PaperSplitRow.day, PaperSplitRow.id)
        )
        return [
            PaperSplit(
                symbol=row.symbol,
                day=row.day,
                new_shares=row.new_shares,
                old_shares=row.old_shares,
                price=row.price,
            )
            for row in rows
        ]

    async def hold(
        self, hold: SplitHold, *, held_at: datetime, quoted: Decimal, previous_close: Decimal | None, signs: str
    ) -> bool:
        """Put a stock on hold, keeping what raised the suspicion; False when it already is."""
        added = await self._session.scalar(
            pg_insert(PaperHoldRow)
            .values(
                **hold.model_dump(), held_at=held_at, quoted=quoted, previous_close=previous_close, signs=signs
            )
            .on_conflict_do_nothing(index_elements=["symbol"], index_where=text("released_at IS NULL"))
            .returning(PaperHoldRow.id)
        )
        return added is not None

    async def holds(self) -> dict[str, SplitHold]:
        """The stocks on hold, by symbol."""
        rows = await self._session.scalars(select(PaperHoldRow).where(PaperHoldRow.released_at.is_(None)))
        return {
            row.symbol: SplitHold(symbol=row.symbol, day=row.day, price=row.price, price_day=row.price_day)
            for row in rows
        }

    async def release(self, symbol: str, released_at: datetime) -> bool:
        released = await self._session.scalar(
            update(PaperHoldRow)
            .where(PaperHoldRow.symbol == symbol, PaperHoldRow.released_at.is_(None))
            .values(released_at=released_at)
            .returning(PaperHoldRow.id)
        )
        return released is not None

    async def mark_pinged(self, held_before: date, pinged_at: datetime) -> list[tuple[str, date]]:
        """The stocks on hold since a session before `held_before` that no Ops ping has named
        yet, each with that session, marked as named."""
        rows = await self._session.execute(
            update(PaperHoldRow)
            .where(
                PaperHoldRow.released_at.is_(None),
                PaperHoldRow.pinged_at.is_(None),
                PaperHoldRow.day < held_before,
            )
            .values(pinged_at=pinged_at)
            .returning(PaperHoldRow.symbol, PaperHoldRow.day)
        )
        return sorted((symbol, day) for symbol, day in rows)
