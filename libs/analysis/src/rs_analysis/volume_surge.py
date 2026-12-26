"""The Volume surge rule: pure, deterministic judgment of one intraday reading.

- Eligibility by price and by normal dollar volume; which listings are a company's shares is
  `rs_analysis.company_shares`.
- Unusual volume fires at VOLUME_MULTIPLE times the stock's normal volume by that time of day.
- Price move fires only with Unusual volume, when the move since the previous close less the
  benchmark's is MOVE_MULTIPLE times the stock's typical daily move. Price alone never fires.
- The raw score is how rare the volume is for the stock: its distance from the normal by then,
  in spreads of the stock's daily volume, both on a log scale. Price plays no part.

Changing a number here, or what the rule reads, bumps RULE_VERSION. The multiples are tuned by
how many stocks hit, never by what the stocks did afterwards.
"""

import math
from bisect import bisect_left
from collections.abc import Collection, Mapping, Sequence
from dataclasses import dataclass
from datetime import date, timedelta
from enum import StrEnum
from statistics import median

from pydantic import BaseModel, ConfigDict

from rs_analysis.intraday import STALE_AFTER, basis_gap, price_today
from rs_analysis.outcomes import (
    TYPICAL_SESSIONS,
    SessionGrid,
    align,
    daily_excess_moves,
    move_multiple,
    typical_daily_move,
    unadjusted_split,
)
from rs_analysis.popularity_score import centre_and_spread
from rs_analysis.price import Gap, Missing, volumes_before
from rs_domain import IntradayReading, StoredDailyBar, UtcDatetime, VolumeKind

RULE_VERSION = "1"

VOLUME_MULTIPLE = 3.0
MOVE_MULTIPLE = 2.0
# What a stock needs to be eligible, a last price and a normal dollar volume a day, and how long
# after the open its readings start being judged. Changing one bumps RULE_VERSION.
MIN_PRICE = 1.0
MIN_DOLLAR_VOLUME = 1_000_000.0
START_AFTER_OPEN = timedelta(minutes=30)


class SubRule(StrEnum):
    UNUSUAL_VOLUME = "unusual_volume"
    PRICE_MOVE = "price_move"


class PriceMissing(StrEnum):
    """Why a hit's price was not compared with the benchmark's."""

    NO_PREVIOUS_CLOSE = "no_previous_close"
    SUSPECTED_SPLIT = "suspected_split"
    NO_BENCHMARK_READING = "no_benchmark_reading"
    NO_BENCHMARK_PREVIOUS_CLOSE = "no_benchmark_previous_close"
    NO_TYPICAL_MOVE = "no_typical_move"


@dataclass(frozen=True)
class Floors:
    """What a stock needs to be eligible: a last price, and a normal dollar volume a day."""

    min_price: float = MIN_PRICE
    min_dollar_volume: float = MIN_DOLLAR_VOLUME


@dataclass(frozen=True)
class VolumeNormal:
    """What a stock's stored daily bars say of one session, from the sessions before it."""

    # The normal full-day volume, and how much the daily volume usually varies (log scale).
    volume: float
    spread: float
    # The latest close, which prices the normal in dollars and stands in for a missing
    # `previous_close`.
    close: float
    # The stored close of the session before, None when its bar is not stored.
    previous_close: float | None

    @property
    def dollar_volume(self) -> float:
        return self.volume * self.close


class VolumeInputs(BaseModel):
    """What a hit was judged on, the floors in force included. The price comparison's
    values are None, and `price_missing` says why, when it could not be made."""

    model_config = ConfigDict(frozen=True)

    price: float
    volume: int
    quote_time: UtcDatetime
    previous_close: float | None
    normal_volume: float
    share_traded: float
    normal_by_time: float
    volume_multiple: float
    volume_spread: float
    normal_dollar_volume: float
    min_price: float
    min_dollar_volume: float
    unusual_at: float = VOLUME_MULTIPLE
    price_move_at: float = MOVE_MULTIPLE
    change: float | None = None
    benchmark_change: float | None = None
    typical_move: float | None = None
    move_multiple: float | None = None
    price_missing: PriceMissing | None = None


class VolumeHit(BaseModel):
    model_config = ConfigDict(frozen=True)

    ticker: str
    polled_at: UtcDatetime
    fired: tuple[SubRule, ...]
    score: float
    inputs: VolumeInputs
    rule_version: str = RULE_VERSION


def is_unusual(volume: int, normal_by_time: float, multiple: float = VOLUME_MULTIPLE) -> bool:
    """Whether `volume` so far is Unusual volume against the normal by then."""
    return volume >= multiple * normal_by_time


def is_price_move(move: float, multiple: float = MOVE_MULTIPLE) -> bool:
    """Whether a move of `move` typical daily moves makes an Unusual volume hit a Price move."""
    return move >= multiple


def volume_kind(fired: Collection[str]) -> VolumeKind:
    """The kind of a hit on which `fired` (sub-rule names) fired."""
    return VolumeKind.PRICE_MOVE if SubRule.PRICE_MOVE in fired else VolumeKind.VOLUME_ONLY


def volume_normals(
    stock: Sequence[StoredDailyBar],
    benchmark: Sequence[StoredDailyBar],
    previous_sessions: Mapping[date, date],
) -> dict[date, VolumeNormal]:
    """The stock's VolumeNormal for each session of `previous_sessions` (which maps it to the
    one before it); a session with too little history or a suspected split has none."""
    closes = {bar.session_date: bar.close for bar in stock}
    normals: dict[date, VolumeNormal] = {}
    for day, earlier in volumes_before(stock, benchmark, previous_sessions.keys()).items():
        if isinstance(earlier, Gap):
            continue
        _, spread = centre_and_spread([math.log1p(volume) for volume in earlier])
        previous = previous_sessions[day]
        normals[day] = VolumeNormal(
            volume=float(median(earlier)),
            spread=spread,
            close=closes[max(session for session in closes if session < day)],
            previous_close=closes.get(previous),
        )
    return normals


def typical_moves(
    stock: Sequence[StoredDailyBar], benchmark: Sequence[StoredDailyBar], days: Collection[date]
) -> dict[date, float]:
    """The stock's typical daily move before each of `days`, as Outcomes define it; a day
    whose history is too short or holds a suspected split has none."""
    grid = SessionGrid(tuple(sorted({bar.session_date for bar in (*stock, *benchmark)})))
    aligned, against = align(grid, stock), align(grid, benchmark)
    moves: dict[date, float] = {}
    for day in days:
        end = bisect_left(grid.days, day)
        first = end - TYPICAL_SESSIONS
        if unadjusted_split(aligned, slice(max(first - 1, 0), end)):
            continue
        typical = typical_daily_move(daily_excess_moves(aligned, against, first, end))
        if typical is not None:
            moves[day] = typical
    return moves


def unusual_volume(
    reading: IntradayReading,
    normal: VolumeNormal,
    *,
    share: float,
    floors: Floors,
    multiple: float = VOLUME_MULTIPLE,
) -> VolumeHit | None:
    """The hit the reading makes on volume, or None. `share` is the share of a day's volume
    usually traded by the reading's time; a `multiple` other than the rule's is for tuning."""
    if reading.price < floors.min_price or normal.dollar_volume < floors.min_dollar_volume:
        return None
    if reading.polled_at - reading.quote_time > STALE_AFTER:
        return None
    volume = reading.judged_volume
    if volume is None or basis_gap(reading, normal.previous_close, normal.close) is not None:
        return None
    by_time = normal.volume * share
    if by_time <= 0 or not is_unusual(volume, by_time, multiple):
        return None
    return VolumeHit(
        ticker=reading.symbol,
        polled_at=reading.polled_at,
        fired=(SubRule.UNUSUAL_VOLUME,),
        score=(math.log1p(volume) - math.log1p(by_time)) / normal.spread,
        inputs=VolumeInputs(
            price=reading.price,
            volume=volume,
            quote_time=reading.quote_time,
            previous_close=reading.previous_close,
            normal_volume=normal.volume,
            share_traded=share,
            normal_by_time=by_time,
            volume_multiple=volume / by_time,
            volume_spread=normal.spread,
            normal_dollar_volume=normal.dollar_volume,
            min_price=floors.min_price,
            min_dollar_volume=floors.min_dollar_volume,
            unusual_at=multiple,
        ),
    )


def with_price_move(
    hit: VolumeHit,
    reading: IntradayReading,
    benchmark: IntradayReading | None,
    typical: float | None,
) -> VolumeHit:
    """The hit with its price comparison: Price move added when the reading's move against the
    benchmark's at the same mark is big enough, or the reason no comparison could be made."""
    today = price_today(reading, benchmark)
    change, against = today.change, today.benchmark_change
    values: dict[str, object] = {"typical_move": typical}
    fired = hit.fired
    if isinstance(change, Gap):
        values["price_missing"] = PriceMissing(change.why.value)
    else:
        values["change"] = change
        # The benchmark's own change is None only for the benchmark, which is never a hit.
        assert against is not None
        if isinstance(against, Gap):
            # Said as the benchmark's, so it does not read as the stock lacking its own.
            values["price_missing"] = (
                PriceMissing.NO_BENCHMARK_PREVIOUS_CLOSE
                if against.why is Missing.NO_PREVIOUS_CLOSE
                else PriceMissing(against.why.value)
            )
        else:
            values["benchmark_change"] = against
            if typical is None:
                values["price_missing"] = PriceMissing.NO_TYPICAL_MOVE
            else:
                multiple = move_multiple(change - against, typical)
                values["move_multiple"] = multiple
                if is_price_move(multiple):
                    fired = (*fired, SubRule.PRICE_MOVE)
    return hit.model_copy(update={"fired": fired, "inputs": hit.inputs.model_copy(update=values)})
