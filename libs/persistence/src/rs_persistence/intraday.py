"""intraday_reading and intraday_poll: the 15-minute readings and the record of each poll."""

from collections.abc import Iterable
from datetime import datetime

from sqlalchemy import insert
from sqlalchemy.ext.asyncio import AsyncSession

from rs_domain import IntradayPoll, IntradayReading
from rs_persistence._bulk import insert_rows
from rs_persistence.models import IntradayPollRow, IntradayReadingRow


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
        )

    async def record_poll(self, poll: IntradayPoll) -> None:
        await self._session.execute(insert(IntradayPollRow).values(poll.model_dump(mode="python")))

    async def has_poll(self, polled_at: datetime) -> bool:
        """Whether the poll of the mark `polled_at` is recorded."""
        return await self._session.get(IntradayPollRow, polled_at) is not None
