"""The earnings calendar as stored: one row per ticker and report date, in a dated snapshot.

`snapshot_date` is the Eastern date the row was fetched, so a snapshot is what the
calendar said that day. `origin` tells the nightly snapshot (a week back to the end
of Nasdaq's forward window) from the one-time backfill of history; a reader of "the
latest snapshot" asks for the nightly origin only.
"""

from collections.abc import Callable, Sized
from datetime import date, timedelta
from enum import StrEnum

from pydantic import BaseModel, ConfigDict, NonNegativeInt

from rs_domain._types import UtcDatetime

# Trading sessions the latest nightly snapshot is trusted for; an older one is not used.
FRESH_FOR_SESSIONS = 2


def sessions_old(
    snapshot_date: date, today: date, sessions_in_range: Callable[[date, date], Sized]
) -> int:
    """The trading sessions since a snapshot's day, to hold against FRESH_FOR_SESSIONS."""
    return len(sessions_in_range(snapshot_date + timedelta(days=1), today))


class EarningsTime(StrEnum):
    PRE_MARKET = "pre_market"
    AFTER_HOURS = "after_hours"


class EarningsOrigin(StrEnum):
    NIGHTLY = "nightly"
    BACKFILL = "backfill"


class StoredEarnings(BaseModel):
    """`fiscal_quarter` is the month the fiscal quarter ends, as `YYYY-MM`; `surprise_pct` is
    Nasdaq's percent surprise. Every vendor figure is None when Nasdaq had none (a forward
    day carries no actual EPS or surprise), and `fetched_at` is when Nasdaq answered."""

    model_config = ConfigDict(frozen=True)

    snapshot_date: date
    origin: EarningsOrigin
    ticker: str
    report_date: date
    time_of_day: EarningsTime | None
    fiscal_quarter: str | None
    eps_forecast: float | None
    estimate_count: NonNegativeInt | None
    eps_actual: float | None
    surprise_pct: float | None
    fetched_at: UtcDatetime
