"""RocketStocks v2 read layer: typed async queries.

Reads only; writes go through rs_persistence repositories. Every function takes
an AsyncSession (the caller owns it) and returns frozen models, never ORM rows.
"""

from rs_query.chains import Chain, SettledOpenInterest, chain, settled_open_interest
from rs_query.daily_bars import DailyBars, daily_bars
from rs_query.earnings import TickerEarnings, ticker_earnings
from rs_query.popularity import PopularityHistory, popularity_history
from rs_query.token_age import schwab_token_issued_at
from rs_query.track_records import track_records
from rs_query.universe import universe_snapshot

__all__ = [
    "Chain",
    "DailyBars",
    "PopularityHistory",
    "SettledOpenInterest",
    "TickerEarnings",
    "chain",
    "daily_bars",
    "popularity_history",
    "schwab_token_issued_at",
    "settled_open_interest",
    "ticker_earnings",
    "track_records",
    "universe_snapshot",
]
