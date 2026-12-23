"""What a new run sets out to do: the session it compares and the company shares it draws."""

import random
from collections.abc import Sequence
from dataclasses import replace
from datetime import date, datetime, timedelta

from rs_analysis.company_shares import is_company_share
from rs_domain import TradingCalendar, UniverseListing, eastern_day
from rs_ingest.tools.volume_probe.runner import BATCH_SIZES, LAST_ROUND_BEFORE_CLOSE
from rs_ingest.tools.volume_probe.store import Plan

# A session closer to its close than this leaves no time to draw the sample and compare it.
LATEST_START = timedelta(hours=2)
_SEARCH_DAYS = 14


def session_to_compare(now: datetime, calendar: TradingCalendar) -> date:
    """Today's session while enough of it is left, else the next one."""
    day = eastern_day(now)
    for _ in range(_SEARCH_DAYS):
        if calendar.is_session(day) and now <= calendar.session_close(day) - LATEST_START:
            return day
        day += timedelta(days=1)
    raise ValueError(f"no session within {_SEARCH_DAYS} days of {now.isoformat()}")


def moved_on(plan: Plan, *, compared_live: bool, now: datetime, calendar: TradingCalendar) -> Plan:
    """A resumed plan whose session can no longer be compared live, and never was, takes another."""
    if compared_live or now <= calendar.session_close(plan.session_day) - LAST_ROUND_BEFORE_CLOSE:
        return plan
    return replace(plan, session_day=session_to_compare(now, calendar))


def build_plan(
    *,
    now: datetime,
    calendar: TradingCalendar,
    listings: Sequence[UniverseListing],
    seed: int,
    pool_size: int,
    per_group: int,
    compare_per_group: int,
) -> Plan:
    shares = sorted(listing.symbol for listing in listings if is_company_share(listing))
    if not shares:
        raise ValueError("the stored Universe holds no company shares")
    random.Random(seed).shuffle(shares)
    return Plan(
        seed=seed,
        session_day=session_to_compare(now, calendar),
        listings=len(listings),
        company_shares=len(shares),
        pool=tuple(shares[:pool_size]),
        batch_symbols=tuple(shares[: BATCH_SIZES[-1]]),
        per_group=per_group,
        compare_per_group=compare_per_group,
    )
