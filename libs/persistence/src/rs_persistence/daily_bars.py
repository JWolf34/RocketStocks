"""daily_bar, bar_request and unpriced_symbol: idempotent bar writes, whole-symbol
replacement, coverage queries, the earliest start asked of the price vendor, and
the record of symbols it cannot price."""

from collections.abc import Collection, Sequence
from datetime import UTC, date, datetime

from sqlalchemy import delete, func, literal, select
from sqlalchemy.dialects.postgresql import insert as pg_insert
from sqlalchemy.ext.asyncio import AsyncSession

from rs_domain import StoredDailyBar, UnpricedSymbol
from rs_persistence._bulk import insert_rows
from rs_persistence.models import BarRequestRow, DailyBarRow, UnpricedSymbolRow


def daily_bar_from_row(row: DailyBarRow) -> StoredDailyBar:
    return StoredDailyBar(
        symbol=row.symbol,
        session_date=row.session_date,
        open=row.open,
        high=row.high,
        low=row.low,
        close=row.close,
        volume=row.volume,
        fetched_at=row.fetched_at.astimezone(UTC),
        adjusted=row.adjusted,
    )


class DailyBarRepository:
    """Caller owns the commit. Bars are validated at the vendor edge (a session
    on the exchange calendar, no epoch-zero stamp) before they reach here."""

    def __init__(self, session: AsyncSession) -> None:
        self._session = session

    async def insert_many(self, bars: Sequence[StoredDailyBar]) -> int:
        """Insert bars, skipping any whose (symbol, session_date) already exists
        (first write wins); returns how many were inserted."""
        return await insert_rows(
            self._session, DailyBarRow, (bar.model_dump(mode="python") for bar in bars), skip_existing=True
        )

    async def replace_symbol(self, symbol: str, bars: Sequence[StoredDailyBar]) -> int:
        """Delete every stored bar of `symbol` and insert `bars`, in the caller's
        transaction; returns how many were inserted. A delete, not an upsert: the
        old series may hold sessions the fresh one lacks, and any left behind would
        sit at the old scale beside the new bars."""
        await self._session.execute(delete(DailyBarRow).where(DailyBarRow.symbol == symbol))
        return await self.insert_many(bars)

    async def list_range(self, symbol: str, start: date, end: date) -> list[StoredDailyBar]:
        """One symbol's bars with session_date in [start, end] (both inclusive),
        oldest first."""
        rows = await self._session.scalars(
            select(DailyBarRow)
            .where(
                DailyBarRow.symbol == symbol,
                DailyBarRow.session_date >= start,
                DailyBarRow.session_date <= end,
            )
            .order_by(DailyBarRow.session_date)
        )
        return [daily_bar_from_row(row) for row in rows]

    async def closes_on(self, symbols: Collection[str], session_date: date) -> dict[str, float]:
        """Each stock's close of `session_date`; symbols with no bar of it are absent."""
        result = await self._session.execute(
            select(DailyBarRow.symbol, DailyBarRow.close).where(
                DailyBarRow.symbol.in_(symbols), DailyBarRow.session_date == session_date
            )
        )
        return {symbol: close for symbol, close in result}

    async def list_many(
        self, symbols: Collection[str], start: date, end: date
    ) -> dict[str, list[StoredDailyBar]]:
        """The bars of `symbols` with session_date in [start, end], oldest first; a symbol
        with none is absent."""
        # The dates go into the SQL itself. Left as parameters, the plan PostgreSQL keeps for a
        # prepared statement guesses the range holds almost nothing and filters a whole chunk
        # by date for every batch of symbols.
        since, until = (literal(day, literal_execute=True) for day in (start, end))
        rows = await self._session.execute(
            select(*DailyBarRow.__table__.columns)
            .where(
                DailyBarRow.symbol.in_(symbols),
                DailyBarRow.session_date >= since,
                DailyBarRow.session_date <= until,
            )
            .order_by(DailyBarRow.symbol, DailyBarRow.session_date)
        )
        bars: dict[str, list[StoredDailyBar]] = {}
        for row in rows.mappings():
            bars.setdefault(row["symbol"], []).append(StoredDailyBar.model_validate(dict(row)))
        return bars

    async def latest_session_dates(self, symbols: Collection[str]) -> dict[str, date]:
        """Newest stored session_date per symbol; symbols with no bars are absent."""
        result = await self._session.execute(
            select(DailyBarRow.symbol, func.max(DailyBarRow.session_date))
            .where(DailyBarRow.symbol.in_(symbols))
            .group_by(DailyBarRow.symbol)
        )
        return {symbol: latest for symbol, latest in result}

    async def session_bounds(self, symbols: Collection[str]) -> dict[str, tuple[date, date]]:
        """Oldest and newest stored session_date per symbol; symbols with no bars are absent."""
        result = await self._session.execute(
            select(DailyBarRow.symbol, func.min(DailyBarRow.session_date), func.max(DailyBarRow.session_date))
            .where(DailyBarRow.symbol.in_(symbols))
            .group_by(DailyBarRow.symbol)
        )
        return {symbol: (first, last) for symbol, first, last in result}

    async def earliest_requested(self, symbols: Collection[str]) -> dict[str, date]:
        """Earliest start already requested of the vendor per symbol; never-requested symbols are absent."""
        result = await self._session.execute(
            select(BarRequestRow.symbol, BarRequestRow.earliest_start).where(BarRequestRow.symbol.in_(symbols))
        )
        return {symbol: start for symbol, start in result}

    async def record_request(self, symbol: str, start: date) -> None:
        """Note that the vendor was asked for history from `start`; only ever moves a symbol's start earlier."""
        stmt = pg_insert(BarRequestRow).values(symbol=symbol, earliest_start=start)
        await self._session.execute(
            stmt.on_conflict_do_update(
                index_elements=[BarRequestRow.symbol],
                set_={"earliest_start": func.least(BarRequestRow.earliest_start, stmt.excluded.earliest_start)},
            )
        )

    async def missing_symbols(self, symbols: Collection[str]) -> list[str]:
        """The given symbols that have no stored bars at all, sorted."""
        have = await self.latest_session_dates(symbols)
        return sorted(set(symbols) - have.keys())

    async def record_unpriced(self, symbol: str, reason: str, now: datetime, *, requested_as: str) -> None:
        """Note a failed pricing attempt asked under the spelling `requested_as`: the
        first call sets first_seen, later calls only advance last_attempt and replace
        the reason and the spelling."""
        stmt = pg_insert(UnpricedSymbolRow).values(
            symbol=symbol, first_seen=now, last_attempt=now, reason=reason, requested_as=requested_as
        )
        await self._session.execute(
            stmt.on_conflict_do_update(
                index_elements=[UnpricedSymbolRow.symbol],
                set_={
                    "last_attempt": stmt.excluded.last_attempt,
                    "reason": stmt.excluded.reason,
                    "requested_as": stmt.excluded.requested_as,
                },
            )
        )

    async def list_unpriced(self) -> list[UnpricedSymbol]:
        """Every unpriced symbol, oldest first_seen first."""
        rows = await self._session.scalars(
            select(UnpricedSymbolRow).order_by(UnpricedSymbolRow.first_seen, UnpricedSymbolRow.symbol)
        )
        return [
            UnpricedSymbol(
                symbol=row.symbol,
                first_seen=row.first_seen.astimezone(UTC),
                last_attempt=row.last_attempt.astimezone(UTC),
                reason=row.reason,
                requested_as=row.requested_as,
            )
            for row in rows
        ]

    async def clear_unpriced(self, symbol: str) -> bool:
        """Forget a symbol once it prices; False if it was not recorded."""
        deleted = await self._session.scalar(
            delete(UnpricedSymbolRow)
            .where(UnpricedSymbolRow.symbol == symbol)
            .returning(UnpricedSymbolRow.symbol)
        )
        return deleted is not None
