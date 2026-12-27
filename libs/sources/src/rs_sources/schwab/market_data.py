"""Schwab market-data calls: a quote, a batch of quotes, and daily and five-minute price history.

All are validated at the edge, and neither reads the clock (the caller stamps
fetched_at). Schwab floors history bounds to Eastern days and reads naive
datetimes in the process's local zone, so callers pass ET session dates and
the adapter sends tz-aware ET bounds.
"""

import logging
import math
from collections.abc import Mapping, Sequence
from datetime import UTC, date, datetime, time
from enum import StrEnum
from typing import Any, NamedTuple
from zoneinfo import ZoneInfo

from pydantic import BaseModel, ConfigDict, Field, NonNegativeInt, ValidationError

from rs_domain import TradingCalendar, UtcDatetime, eastern_day
from rs_sources.errors import SourceError
from rs_sources.schwab.client import translate_auth_errors
from rs_sources.schwab.symbols import schwab_symbol

logger = logging.getLogger(__name__)

_EASTERN = ZoneInfo("America/New_York")


class SchwabResponseError(SourceError):
    """A non-OK or unusable Schwab response; `status_code` is set for the former."""


class Quote(BaseModel):
    """Latest quote; `previous_close` is the prior session's close."""

    model_config = ConfigDict(frozen=True)

    symbol: str
    last_price: float = Field(gt=0, allow_inf_nan=False)
    previous_close: float = Field(gt=0, allow_inf_nan=False)
    quote_time: UtcDatetime
    volume: NonNegativeInt


class BatchQuote(BaseModel):
    """One stock's entry of a batch quote; `previous_close` is None when Schwab gave none,
    and `trade_time`, when `last_price` was traded, likewise."""

    model_config = ConfigDict(frozen=True)

    symbol: str
    last_price: float = Field(gt=0, allow_inf_nan=False)
    previous_close: float | None = Field(default=None, gt=0, allow_inf_nan=False)
    quote_time: UtcDatetime
    volume: NonNegativeInt
    trade_time: UtcDatetime | None = None


class QuoteBatch(BaseModel):
    """What one batch quote call answered, under the symbols asked for. `unusable` are the
    stocks Schwab should have quoted and did not usably; a stock in neither is one Schwab
    says it does not know."""

    model_config = ConfigDict(frozen=True)

    quotes: tuple[BatchQuote, ...] = ()
    unusable: tuple[str, ...] = ()


class DailyBar(BaseModel):
    """One validated daily candle keyed by its Eastern session date."""

    model_config = ConfigDict(frozen=True)

    symbol: str
    session_date: date
    open: float = Field(gt=0, allow_inf_nan=False)
    high: float = Field(gt=0, allow_inf_nan=False)
    low: float = Field(gt=0, allow_inf_nan=False)
    close: float = Field(gt=0, allow_inf_nan=False)
    volume: NonNegativeInt


class RejectReason(StrEnum):
    EPOCH_ZERO = "epoch_zero"
    NOT_A_SESSION = "not_a_session"
    OUTSIDE_WINDOW = "outside_window"
    DUPLICATE_SESSION = "duplicate_session"
    MALFORMED = "malformed"


class RejectedBar(BaseModel):
    """A candle that failed edge validation, kept so the caller can count it."""

    model_config = ConfigDict(frozen=True)

    symbol: str
    reason: RejectReason
    timestamp_ms: int | None = None
    session_date: date | None = None


class DailyHistory(BaseModel):
    """Accepted bars in session order plus every reject.

    Schwab answers an unknown symbol and a non-session window alike with an
    empty history; callers tell "unpriceable" from the empty `bars` and
    `rejects`.
    """

    model_config = ConfigDict(frozen=True)

    bars: tuple[DailyBar, ...] = ()
    rejects: tuple[RejectedBar, ...] = ()


def response_payload(response: Any, symbol: str) -> dict[str, Any]:
    """The JSON object of a 200 response; SchwabResponseError for any other outcome."""
    if response.status_code != 200:
        raise SchwabResponseError(f"{symbol}: HTTP {response.status_code}", response.status_code)
    try:
        payload = response.json()
    except ValueError as exc:
        raise SchwabResponseError(f"{symbol}: response is not JSON") from exc
    if not isinstance(payload, dict):
        raise SchwabResponseError(f"{symbol}: unexpected response shape")
    return payload


def _utc_from_millis(millis: int) -> datetime:
    return datetime.fromtimestamp(millis / 1000, tz=UTC)


def _trade_time(millis: Any) -> datetime | None:
    """When the last trade was made; None when Schwab gave no usable time, which leaves the
    rest of the quote good."""
    try:
        return _utc_from_millis(millis) if millis > 0 else None
    except (TypeError, ValueError, OverflowError, OSError):
        return None


def _quote_fields(raw: dict[str, Any]) -> dict[str, Any]:
    """What a single and a batch quote read alike from an entry's `quote` block."""
    if raw["quoteTime"] <= 0:
        raise ValueError("quoteTime is not a positive epoch")
    return {
        "last_price": raw["lastPrice"],
        "quote_time": _utc_from_millis(raw["quoteTime"]),
        "volume": raw["totalVolume"],
    }


class FiveMinuteBar(NamedTuple):
    """One five-minute candle; `start` is the bucket's start in UTC. A tuple, not a model:
    one stock's history is tens of thousands of them."""

    start: datetime
    close: float
    volume: int


class FiveMinuteHistory(BaseModel):
    """The accepted candles in time order, extended hours included. An Eastern day in
    `broken_days` had a candle that failed edge validation, so its volume cannot be summed."""

    model_config = ConfigDict(frozen=True)

    bars: tuple[FiveMinuteBar, ...] = ()
    broken_days: frozenset[date] = frozenset()


def _eastern_window(start: date, end: date) -> tuple[datetime, datetime]:
    """The first and last second of the Eastern days `start` to `end`. A full-day window also
    keeps start == end off Schwab's zero-width 400."""
    if start > end:
        raise ValueError(f"start {start} is after end {end}")
    return (
        datetime.combine(start, time.min, tzinfo=_EASTERN),
        datetime.combine(end, time(23, 59, 59), tzinfo=_EASTERN),
    )


def five_minute_candles(
    payload: Mapping[str, Any], *, within: tuple[datetime, datetime] | None = None
) -> tuple[FiveMinuteHistory, int]:
    """The usable candles of a five-minute price history answer, and how many were rejected.

    Of repeated starts the last is kept. A candle with a time but an unusable close or volume
    also marks its Eastern day broken. A candle outside `within` is left out uncounted.
    """
    bars: dict[datetime, FiveMinuteBar] = {}
    broken: set[date] = set()
    rejected = 0
    for candle in payload.get("candles") or []:
        try:
            millis = candle["datetime"]
            if millis <= 0:
                raise ValueError("datetime is not a positive epoch")
            begins = _utc_from_millis(millis)
        except (KeyError, TypeError, ValueError, OverflowError, OSError):
            rejected += 1
            continue
        if within is not None and not within[0] <= begins <= within[1]:
            continue
        try:
            close, volume = float(candle["close"]), int(candle["volume"])
            if not (math.isfinite(close) and close > 0 and volume >= 0):
                raise ValueError("unusable close or volume")
        except (KeyError, TypeError, ValueError, OverflowError):
            rejected += 1
            broken.add(eastern_day(begins))
            continue
        bars[begins] = FiveMinuteBar(begins, close, volume)
    ordered = tuple(bars[begins] for begins in sorted(bars))
    return FiveMinuteHistory(bars=ordered, broken_days=frozenset(broken)), rejected


class SchwabMarketData:
    """Quote and price history over the daemon's ONE schwab-py async client."""

    def __init__(self, client: Any, calendar: TradingCalendar) -> None:
        self._client = client
        self._calendar = calendar

    async def quote(self, symbol: str) -> Quote | None:
        """Latest quote, or None when Schwab does not know the symbol."""
        symbol = symbol.strip().upper()
        with translate_auth_errors():
            response = await self._client.get_quotes([symbol])
        payload = response_payload(response, symbol)
        entry = payload.get(symbol)
        if not isinstance(entry, dict) or not isinstance(entry.get("quote"), dict):
            return None
        raw = entry["quote"]
        try:
            return Quote(symbol=symbol, previous_close=raw["closePrice"], **_quote_fields(raw))
        except (KeyError, TypeError, ValueError, OverflowError, OSError, ValidationError) as exc:
            raise SchwabResponseError(f"{symbol}: unusable quote ({exc})") from exc

    async def quotes(self, symbols: Sequence[str]) -> QuoteBatch:
        """Latest quotes of Universe symbols `symbols`, in one call.

        Each is asked the way Schwab spells it and answered under the symbol given.
        One unusable entry does not fail the others.
        """
        spelled = {schwab_symbol(symbol): symbol for symbol in symbols}
        with translate_auth_errors():
            response = await self._client.get_quotes(list(spelled))
        payload = response_payload(response, f"{len(spelled)} quotes")
        errors = payload.get("errors")
        unknown = set(errors.get("invalidSymbols") or ()) if isinstance(errors, dict) else set()
        quotes: list[BatchQuote] = []
        unusable: list[str] = []
        for asked, symbol in spelled.items():
            entry: Any = payload.get(asked)
            if entry is None and asked in unknown:
                continue
            try:
                raw = entry["quote"]
                fields = _quote_fields(raw)  # first: a block that is no object is a TypeError here
                previous_close = raw.get("closePrice") or None
                trade_time = _trade_time(raw.get("tradeTime"))
                quotes.append(
                    BatchQuote(symbol=symbol, previous_close=previous_close, trade_time=trade_time, **fields)
                )
            except (KeyError, TypeError, ValueError, OverflowError, OSError):
                unusable.append(symbol)
        return QuoteBatch(quotes=tuple(quotes), unusable=tuple(unusable))

    async def daily_history(self, symbol: str, start: date, end: date) -> DailyHistory:
        """Daily OHLCV of Universe symbol `symbol` for ET session dates `start` to `end`, inclusive.

        The request is spelled the way Schwab knows the symbol; the bars carry `symbol` itself.
        """
        window_start, window_end = _eastern_window(start, end)
        symbol = symbol.strip().upper()
        spelled = schwab_symbol(symbol)
        with translate_auth_errors():
            response = await self._client.get_price_history_every_day(
                spelled,
                start_datetime=window_start,
                end_datetime=window_end,
                need_extended_hours_data=False,
            )
        payload = response_payload(response, spelled)
        bars: list[DailyBar] = []
        rejects: list[RejectedBar] = []
        seen: set[date] = set()
        for candle in payload.get("candles") or []:
            outcome = self._validate_candle(symbol, candle, start, end, seen)
            if isinstance(outcome, DailyBar):
                seen.add(outcome.session_date)
                bars.append(outcome)
            else:
                rejects.append(outcome)
        if rejects:
            logger.warning(
                "%s: rejected %d daily bar(s): %s", symbol, len(rejects), sorted({r.reason for r in rejects})
            )
        bars.sort(key=lambda bar: bar.session_date)
        return DailyHistory(bars=tuple(bars), rejects=tuple(rejects))

    async def five_minute_history(self, symbol: str, start: date, end: date) -> FiveMinuteHistory:
        """Five-minute candles of Universe symbol `symbol` for the Eastern days `start` to `end`,
        extended hours included. Schwab holds only its latest months, whatever `start` asks."""
        window_start, window_end = _eastern_window(start, end)
        spelled = schwab_symbol(symbol)
        with translate_auth_errors():
            response = await self._client.get_price_history_every_five_minutes(
                spelled,
                start_datetime=window_start,
                end_datetime=window_end,
                need_extended_hours_data=True,
            )
        payload = response_payload(response, spelled)
        history, rejected = five_minute_candles(payload, within=(window_start, window_end))
        if rejected:
            logger.warning("%s: rejected %d five-minute candle(s)", spelled, rejected)
        return history

    def _validate_candle(
        self, symbol: str, candle: Any, start: date, end: date, seen: set[date]
    ) -> DailyBar | RejectedBar:
        millis = candle.get("datetime") if isinstance(candle, dict) else None
        if isinstance(millis, bool) or not isinstance(millis, int | float) or not math.isfinite(millis):
            return RejectedBar(symbol=symbol, reason=RejectReason.MALFORMED)
        millis = int(millis)
        if millis == 0:
            return RejectedBar(symbol=symbol, reason=RejectReason.EPOCH_ZERO, timestamp_ms=0)
        try:
            session_date = _utc_from_millis(millis).astimezone(_EASTERN).date()
        except (OverflowError, OSError, ValueError):
            return RejectedBar(symbol=symbol, reason=RejectReason.MALFORMED, timestamp_ms=millis)

        def reject(reason: RejectReason) -> RejectedBar:
            return RejectedBar(symbol=symbol, reason=reason, timestamp_ms=millis, session_date=session_date)

        try:
            is_session = self._calendar.is_session(session_date)
        except ValueError:
            # Outside the calendar's supported range (e.g. 1969-12-31): not a session.
            is_session = False
        if not is_session:
            return reject(RejectReason.NOT_A_SESSION)
        if not start <= session_date <= end:
            return reject(RejectReason.OUTSIDE_WINDOW)
        if session_date in seen:
            return reject(RejectReason.DUPLICATE_SESSION)
        try:
            return DailyBar(
                symbol=symbol,
                session_date=session_date,
                open=candle["open"],
                high=candle["high"],
                low=candle["low"],
                close=candle["close"],
                volume=candle["volume"],
            )
        except (KeyError, ValidationError):
            return reject(RejectReason.MALFORMED)
