"""intraday_reading, intraday_poll and intraday_backfill: the 15-minute readings, the record
of each poll and of each stock's backfill."""

from collections.abc import Collection, Iterable, Mapping
from datetime import UTC, date, datetime

from sqlalchemy import Double, Text, bindparam, case, exists, func, insert, or_, select
from sqlalchemy.dialects.postgresql import ARRAY, TIMESTAMP
from sqlalchemy.dialects.postgresql import insert as pg_insert
from sqlalchemy.ext.asyncio import AsyncSession

from rs_domain import (
    IntradayBackfill,
    IntradayPoll,
    IntradayReading,
    ReadingOrigin,
    eastern_day,
)
from rs_persistence._bulk import insert_rows
from rs_persistence.models import (
    IntradayBackfillRow,
    IntradayPollRow,
    IntradayReadingRow,
)


class IntradayRepository:
    """Caller owns the commit, so a poll's readings and its record commit together."""

    def __init__(self, session: AsyncSession) -> None:
        self._session = session

    async def insert_readings(self, readings: Iterable[IntradayReading]) -> int:
        """Insert readings, skipping any whose (polled_at, symbol) is stored (first write
        wins); returns how many were inserted."""
        return await insert_rows(
            self._session,
            IntradayReadingRow,
            (reading.model_dump(mode="python") for reading in readings),
            skip_existing=True,
            # The backfill stores thousands of rows per stock.
            as_parameters=True,
        )

    async def last_prices_by_day(self, symbol: str, since: datetime) -> dict[date, float]:
        """The stock's last reading of each Eastern day, from `since` on: the last live one,
        and a backfilled one only for a day with none. A backfilled price may be restated for a
        split that came later, while a live one is the price as traded."""
        rows = await self._session.execute(
            select(IntradayReadingRow.polled_at, IntradayReadingRow.price)
            .where(IntradayReadingRow.symbol == symbol, IntradayReadingRow.polled_at >= since)
            # The last of each day wins below, so the live ones go after the backfilled.
            .order_by(IntradayReadingRow.origin == ReadingOrigin.LIVE, IntradayReadingRow.polled_at)
        )
        return {eastern_day(polled_at): price for polled_at, price in rows}

    async def record_poll(self, poll: IntradayPoll) -> None:
        await self._session.execute(insert(IntradayPollRow).values(poll.model_dump(mode="python")))

    async def has_poll(self, polled_at: datetime) -> bool:
        """Whether the poll of the mark `polled_at` is recorded."""
        return await self._session.get(IntradayPollRow, polled_at) is not None

    async def polled_among(self, marks: Iterable[datetime]) -> set[datetime]:
        """Those of `marks` whose poll is recorded."""
        polled = await self._session.scalars(
            select(IntradayPollRow.polled_at).where(IntradayPollRow.polled_at.in_(list(marks)))
        )
        return set(polled)

    async def has_judged_readings(self, start: datetime, end: datetime) -> bool:
        """Whether any stock has a reading with a mark in [start, end) that can be judged:
        live, or backfilled with a scale factor."""
        row = IntradayReadingRow
        judged = or_(row.origin == ReadingOrigin.LIVE, row.volume_scale.is_not(None))
        return bool(
            await self._session.scalar(select(exists().where(row.polled_at >= start, row.polled_at < end, judged)))
        )

    async def earliest_reading_at(self) -> datetime | None:
        """The mark of the oldest stored reading of any stock, None with none stored."""
        return await self._session.scalar(select(func.min(IntradayReadingRow.polled_at)))

    async def prices_at(self, symbols: Collection[str], marks: Collection[datetime]) -> dict[tuple[str, datetime], float]:
        """The price of each of `symbols` at each of `marks` it has a reading for."""
        if not symbols or not marks:
            return {}
        row = IntradayReadingRow
        found = await self._session.execute(
            select(row.symbol, row.polled_at, row.price).where(
                row.symbol.in_(symbols),
                row.polled_at.in_(marks),
                # The range lets the hypertable skip every other chunk.
                row.polled_at >= min(marks),
                row.polled_at <= max(marks),
            )
        )
        return {(symbol, mark.astimezone(UTC)): price for symbol, mark, price in found}

    async def readings_of(self, symbol: str, start: datetime, end: datetime) -> list[IntradayReading]:
        """One stock's readings with a mark in [start, end), oldest first."""
        row = IntradayReadingRow
        rows = await self._session.scalars(
            select(row).where(row.symbol == symbol, row.polled_at >= start, row.polled_at < end).order_by(row.polled_at)
        )
        return [IntradayReading.model_validate(found, from_attributes=True) for found in rows]

    async def readings_at_least(
        self,
        volumes: Mapping[str, float],
        shares: Mapping[datetime, float],
        *,
        min_price: float,
        origin: ReadingOrigin | None = None,
    ) -> list[IntradayReading]:
        """The readings at the marks of `shares` of the stocks of `volumes`, priced `min_price`
        or more, whose `judged_volume` is at least the stock's figure times the mark's. The database
        compares, so the few such stocks are read without loading the whole Universe."""
        if not volumes or not shares:
            return []
        stocks = (
            func.unnest(
                bindparam("symbols", list(volumes), ARRAY(Text)),
                bindparam("volumes", list(volumes.values()), ARRAY(Double)),
            )
            .table_valued("symbol", "volume")
            .render_derived(name="stock")
        )
        marks = (
            func.unnest(
                bindparam("marks", list(shares), ARRAY(TIMESTAMP(timezone=True))),
                bindparam("shares", list(shares.values()), ARRAY(Double)),
            )
            .table_valued("polled_at", "share")
            .render_derived(name="mark")
        )
        row = IntradayReadingRow
        # `IntradayReading.judged_volume` in SQL: NULL, so never enough, without a factor.
        # Both round half to even.
        judged = case(
            (row.origin == ReadingOrigin.LIVE, row.volume), else_=func.round(row.volume * row.volume_scale)
        )
        query = (
            select(*row.__table__.columns)
            .join(stocks, stocks.c.symbol == row.symbol)
            .join(marks, marks.c.polled_at == row.polled_at)
            # The range lets the hypertable skip every other chunk.
            .where(row.polled_at >= min(shares), row.polled_at <= max(shares))
            .where(judged >= stocks.c.volume * marks.c.share, row.price >= min_price)
        )
        if origin is not None:
            query = query.where(row.origin == origin)
        found = await self._session.execute(query)
        return [IntradayReading.model_validate(dict(one)) for one in found.mappings()]

    async def backfills(self) -> dict[str, IntradayBackfill]:
        """Every stock's backfill record, by symbol."""
        rows = await self._session.scalars(select(IntradayBackfillRow))
        return {row.symbol: IntradayBackfill.model_validate(row, from_attributes=True) for row in rows}

    async def record_backfill(self, backfill: IntradayBackfill) -> None:
        """Store the stock's record, replacing an earlier one."""
        values = backfill.model_dump(mode="python")
        statement = pg_insert(IntradayBackfillRow).values(values)
        await self._session.execute(
            statement.on_conflict_do_update(
                index_elements=["symbol"], set_={key: value for key, value in values.items() if key != "symbol"}
            )
        )
