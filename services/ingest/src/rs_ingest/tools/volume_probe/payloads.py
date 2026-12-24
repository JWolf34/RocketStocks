"""What the probe reads out of Schwab's price history and quote payloads. Five-minute bars are
read by the adapter's own parser, so the probe keeps what the backfill keeps."""

from collections.abc import Iterable, Mapping
from datetime import UTC, date, datetime, timedelta
from typing import Any, NamedTuple

from rs_analysis.price import normal_volume
from rs_domain import eastern_day
from rs_sources.schwab import FiveMinuteBar, five_minute_candles

BUCKET = timedelta(minutes=5)


class Candle(NamedTuple):
    start: datetime  # UTC
    volume: int
    close: float


def daily_candles(payload: Mapping[str, Any]) -> list[Candle]:
    """The usable daily candles in time order; one that is malformed or has no real time is
    left out."""
    found = []
    for raw in payload.get("candles") or []:
        try:
            if raw["datetime"] <= 0:
                continue
            start = datetime.fromtimestamp(raw["datetime"] / 1000, tz=UTC)
            found.append(Candle(start, int(raw["volume"]), float(raw["close"])))
        except (KeyError, TypeError, ValueError, OverflowError, OSError):
            continue
    return sorted(found)


def five_minute_days(payload: Mapping[str, Any]) -> dict[date, list[FiveMinuteBar]]:
    """The five-minute bars in time order by Eastern day, broken days left out."""
    history, _ = five_minute_candles(payload)
    return {day: bars for day, bars in by_day(history.bars).items() if day not in history.broken_days}


def by_day[Bar: (Candle, FiveMinuteBar)](found: Iterable[Bar]) -> dict[date, list[Bar]]:
    days: dict[date, list[Bar]] = {}
    for candle in found:
        days.setdefault(eastern_day(candle.start), []).append(candle)
    return days


def volume_until(bars: list[FiveMinuteBar], moment: datetime) -> float:
    """The volume of one day's bars up to `moment`, the bar it falls in counted in proportion."""
    total = 0.0
    for bar in bars:
        if bar.start < moment:
            total += bar.volume * min((moment - bar.start) / BUCKET, 1.0)
    return total


def normal_dollar_volume(payload: Mapping[str, Any], today: date) -> float | None:
    """The median volume of the sessions before `today` times the latest of their closes;
    None with too few of them."""
    earlier = [bar for bar in daily_candles(payload) if eastern_day(bar.start) < today]
    median = normal_volume([bar.volume for bar in earlier])
    return None if median is None else median * earlier[-1].close


def quote_volumes(payload: Mapping[str, Any]) -> dict[str, int]:
    """Volume so far per symbol (Schwab's spelling) of a quote answer."""
    volumes = {}
    for symbol, entry in payload.items():
        quote = entry.get("quote") if isinstance(entry, Mapping) else None
        volume = quote.get("totalVolume") if isinstance(quote, Mapping) else None
        if isinstance(volume, int):
            volumes[symbol] = volume
    return volumes


def answered_symbols(payload: Mapping[str, Any]) -> int:
    """How many of the symbols asked a quote answer accounts for: quoted, or named invalid."""
    errors = payload.get("errors")
    invalid = errors.get("invalidSymbols") if isinstance(errors, Mapping) else None
    quoted = sum(isinstance(entry, Mapping) and "quote" in entry for entry in payload.values())
    return quoted + (len(invalid) if isinstance(invalid, list) else 0)
