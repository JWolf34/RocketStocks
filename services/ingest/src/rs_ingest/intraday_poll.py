"""intraday_poll: a reading of every stock every 15 minutes of the regular session.

The marks run from 15 minutes after the open to the close, half days included. A poll asks
batch quotes for the latest Universe and SPY and stores, in one transaction, a reading per
stock quoted and the record of how many were asked, read and failed. A stock without a
reading is unobserved. A mark is polled when it is due or not at all, and once: a run that
finds the mark recorded does nothing. The readings of the stocks held in paper trading, and of
SPY, are then judged for a split.
"""

import logging
from datetime import datetime, timedelta
from itertools import batched

from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from rs_domain import (
    BENCHMARK,
    INTRADAY_POLL_MINUTES,
    Clock,
    IntradayPoll,
    IntradayReading,
    ReadingOrigin,
    TradingCalendar,
    eastern_day,
    session_marks,
)
from rs_ingest.monitored import BatchQuoteSource, finish_sweep
from rs_ingest.rate_limit import RateLimiter
from rs_ingest.splits import held_symbols, hold_suspects
from rs_observability import HealthTracker, Source, SweepTally
from rs_persistence import IntradayRepository, UniverseRepository
from rs_sources.schwab import (
    TOKEN_ERRORS,
    BatchQuote,
    SchwabFailure,
    schwab_failure,
)

logger = logging.getLogger(__name__)

# Symbols per quote call. 13,000 stocks are about 65 calls, half a minute of the shared budget.
QUOTE_BATCH_SIZE = 200
# A run starting later than this after its mark (a sign-in that reopened the token gate)
# would store later prices under the mark, so the poll is left missed.
MAX_LATE = timedelta(minutes=5)


def due_mark(calendar: TradingCalendar, now: datetime) -> datetime | None:
    """The mark to poll at `now`, or None when none is due."""
    mark = now.replace(minute=now.minute - now.minute % INTRADAY_POLL_MINUTES, second=0, microsecond=0)
    if now - mark > MAX_LATE:
        return None
    return mark if mark in session_marks(calendar, eastern_day(mark)) else None


async def poll_intraday(
    *,
    session_factory: async_sessionmaker[AsyncSession],
    source: BatchQuoteSource,
    limiter: RateLimiter,
    calendar: TradingCalendar,
    clock: Clock,
    health: HealthTracker,
) -> None:
    """Poll the mark due now, if any. Raises `SourceFailed`, with the poll stored, when more
    than about 5% of the stocks failed. A dead token raises and stores nothing."""
    mark = due_mark(calendar, clock.now())
    if mark is None:
        return
    async with session_factory() as session:
        if await IntradayRepository(session).has_poll(mark):
            return
        listed = await UniverseRepository(session).latest_symbols()
    symbols = list(dict.fromkeys([BENCHMARK, *listed]))

    quotes: list[BatchQuote] = []
    failed = 0
    rate_limited = False
    for number, batch in enumerate(batched(symbols, QUOTE_BATCH_SIZE, strict=False)):
        await limiter.acquire()
        try:
            answer = await source.quotes(batch)
        except TOKEN_ERRORS:
            raise
        except Exception as exc:
            logger.warning("intraday quotes of %d stocks failed (%s)", len(batch), type(exc).__name__)
            if schwab_failure(exc) is SchwabFailure.RATE_LIMITED:
                # Over the budget: stop asking, and count what was never read as failed.
                rate_limited = True
                failed += len(symbols) - number * QUOTE_BATCH_SIZE
                break
            failed += len(batch)
            continue
        quotes.extend(answer.quotes)
        failed += len(answer.unusable)

    readings = [
        IntradayReading(
            polled_at=mark,
            symbol=quote.symbol,
            price=quote.last_price,
            previous_close=quote.previous_close,
            volume=quote.volume,
            quote_time=quote.quote_time,
            origin=ReadingOrigin.LIVE,
        )
        for quote in quotes
    ]
    record = IntradayPoll(
        polled_at=mark, asked=len(symbols), read=len(readings), failed=failed, completed_at=clock.now()
    )
    async with session_factory() as session:
        repository = IntradayRepository(session)
        await repository.insert_readings(readings)
        await repository.record_poll(record)
        await session.commit()
    logger.info(
        "intraday poll of %s: %d asked, %d read, %d failed", mark.isoformat(), record.asked, record.read, failed
    )
    tally = SweepTally(attempted=record.asked, failed=failed, source_wide=rate_limited, unit="stock quotes")
    # A poll that pings stops at its report, so the readings are judged first.
    async with session_factory() as session:
        watched = {BENCHMARK} | await held_symbols(session)
    await hold_suspects(session_factory, calendar, [q for q in quotes if q.symbol in watched], clock.now())
    await finish_sweep(health, Source.SCHWAB_INTRADAY, tally)
