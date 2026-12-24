"""intraday_reading, intraday_poll and intraday_backfill: the 15-minute readings, the record
of each poll and of each stock's backfill."""

from collections.abc import Iterable
from datetime import date, datetime

from sqlalchemy import insert, select
from sqlalchemy.dialects.postgresql import insert as pg_insert
from sqlalchemy.ext.asyncio import AsyncSession

from rs_domain import IntradayBackfill, IntradayPoll, IntradayReading, eastern_day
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
        """The stock's last reading of each Eastern day, from `since` on."""
        rows = await self._session.execute(
            select(IntradayReadingRow.polled_at, IntradayReadingRow.price)
            .where(IntradayReadingRow.symbol == symbol, IntradayReadingRow.polled_at >= since)
            .order_by(IntradayReadingRow.polled_at)
        )
        return {eastern_day(polled_at): price for polled_at, price in rows}

    async def record_poll(self, poll: IntradayPoll) -> None:
        await self._session.execute(insert(IntradayPollRow).values(poll.model_dump(mode="python")))

    async def has_poll(self, polled_at: datetime) -> bool:
        """Whether the poll of the mark `polled_at` is recorded."""
        return await self._session.get(IntradayPollRow, polled_at) is not None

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
