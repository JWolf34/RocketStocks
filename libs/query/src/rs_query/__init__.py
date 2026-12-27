"""RocketStocks v2 read layer: typed async queries.

Reads only; writes go through rs_persistence repositories. Every function takes
an AsyncSession (the caller owns it) and returns frozen models, never ORM rows.
"""

from rs_query.alerts import announcements
from rs_query.chains import (
    Chain,
    EveningSession,
    SettledOpenInterest,
    chain,
    evening_sessions,
    settled_open_interest,
    settled_open_interest_as_of,
)
from rs_query.daily_bars import (
    DailyBars,
    bars_with_benchmark,
    daily_bars,
    daily_bars_as_of,
)
from rs_query.earnings import (
    TickerEarnings,
    UpcomingEarnings,
    ticker_earnings,
    upcoming_earnings,
)
from rs_query.intraday import (
    GapReason,
    IntradayReadings,
    ReadingGap,
    intraday_readings,
    latest_reading,
    polled_on_day,
    readings_begin,
)
from rs_query.popularity import (
    LatestPopularity,
    PopularityHistory,
    daily_mentions,
    latest_popularity,
    popularity_begins,
    popularity_history,
    popularity_window,
)
from rs_query.prices import LatestPrices, latest_prices
from rs_query.token_age import schwab_token_issued_at
from rs_query.track_records import latest_track_records, stock_outcomes, track_records
from rs_query.universe import (
    optionable,
    search_universe,
    security_name,
    universe_header,
    universe_listing,
    universe_snapshot,
)

__all__ = [
    "Chain",
    "DailyBars",
    "EveningSession",
    "GapReason",
    "IntradayReadings",
    "LatestPopularity",
    "LatestPrices",
    "PopularityHistory",
    "ReadingGap",
    "SettledOpenInterest",
    "TickerEarnings",
    "UpcomingEarnings",
    "announcements",
    "bars_with_benchmark",
    "chain",
    "daily_bars",
    "daily_bars_as_of",
    "daily_mentions",
    "evening_sessions",
    "intraday_readings",
    "latest_popularity",
    "latest_prices",
    "latest_reading",
    "latest_track_records",
    "optionable",
    "polled_on_day",
    "popularity_begins",
    "popularity_history",
    "popularity_window",
    "readings_begin",
    "schwab_token_issued_at",
    "search_universe",
    "security_name",
    "settled_open_interest",
    "settled_open_interest_as_of",
    "stock_outcomes",
    "ticker_earnings",
    "track_records",
    "universe_header",
    "universe_listing",
    "universe_snapshot",
    "upcoming_earnings",
]
