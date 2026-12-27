"""Every Schwab call: client factory, quotes, price history and option chains, and how one failed.

The REST adapters keep schwab-py and authlib inside this package.
"""

from rs_sources.schwab.client import (
    SchwabAuthError,
    TokenMissingError,
    TokenStore,
    build_schwab_client,
    translate_auth_errors,
)
from rs_sources.schwab.failures import TOKEN_ERRORS, SchwabFailure, schwab_failure
from rs_sources.schwab.market_data import (
    BatchQuote,
    DailyBar,
    DailyHistory,
    FiveMinuteBar,
    FiveMinuteHistory,
    Quote,
    QuoteBatch,
    RejectedBar,
    RejectReason,
    SchwabMarketData,
    SchwabResponseError,
    five_minute_candles,
)
from rs_sources.schwab.oauth import CallbackRejected, ExchangeFailed, SchwabOAuth
from rs_sources.schwab.option_chain import (
    OptionChain,
    SchwabOptionChains,
    normalize_chain,
)
from rs_sources.schwab.symbols import schwab_symbol

__all__ = [
    "TOKEN_ERRORS",
    "BatchQuote",
    "CallbackRejected",
    "DailyBar",
    "DailyHistory",
    "ExchangeFailed",
    "FiveMinuteBar",
    "FiveMinuteHistory",
    "OptionChain",
    "Quote",
    "QuoteBatch",
    "RejectReason",
    "RejectedBar",
    "SchwabAuthError",
    "SchwabFailure",
    "SchwabMarketData",
    "SchwabOptionChains",
    "SchwabOAuth",
    "SchwabResponseError",
    "TokenMissingError",
    "TokenStore",
    "build_schwab_client",
    "five_minute_candles",
    "normalize_chain",
    "schwab_failure",
    "schwab_symbol",
    "translate_auth_errors",
]
