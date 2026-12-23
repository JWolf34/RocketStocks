"""An intraday reading's maths: what a stock is doing in one session, pure and deterministic.

- The price change is from the previous close the reading carries, beside the benchmark's
  at the same mark.
- Normal volume by a time of day is the stock's normal full-day volume times the share of a
  day's volume the market has usually traded by then. The share comes from one curve,
  indexed by the share of the session elapsed, so that half days work.

A number that cannot be computed is a Gap that says why.
"""

from collections.abc import Sequence
from dataclasses import dataclass
from datetime import date, datetime, timedelta

import numpy as np

from rs_analysis.outcomes import split_factor, usable
from rs_analysis.price import Gap, Missing, normal_volume_before
from rs_domain import IntradayReading, StoredDailyBar

# (share of the session elapsed, share of the day's volume traded by then), in order, as the
# volume probe's summary prints it. Empty until the measured curve is stored here: without
# one there is no normal for a time of day.
VOLUME_CURVE: tuple[tuple[float, float], ...] = ()

# A reading older than this while the market is open is labelled old.
STALE_AFTER = timedelta(minutes=30)


def session_elapsed(moment: datetime, opens: datetime, closes: datetime) -> float:
    """The share of the session from `opens` to `closes` that had passed at `moment`, 0 to 1."""
    return min(max((moment - opens) / (closes - opens), 0.0), 1.0)


def share_traded(curve: Sequence[tuple[float, float]], elapsed: float) -> float:
    """The share of a day's volume usually traded once `elapsed` of the session has passed:
    on the straight line between the curve's points, starting from nothing at the open."""
    points = [(0.0, 0.0), *curve]
    return float(np.interp(elapsed, [x for x, _ in points], [share for _, share in points]))


@dataclass(frozen=True)
class PriceToday:
    change: float | Gap
    # The benchmark's change at the same mark; None for the benchmark itself.
    benchmark_change: float | Gap | None


@dataclass(frozen=True)
class VolumeToday:
    volume: int
    # The stock's normal volume by the reading's time of day.
    normal: float | Gap


def _change(reading: IntradayReading) -> float | Gap:
    if reading.suspected_split:
        return Gap(Missing.SUSPECTED_SPLIT)
    if reading.previous_close is None or not usable(reading.previous_close):
        return Gap(Missing.NO_PREVIOUS_CLOSE)
    return reading.price / reading.previous_close - 1.0


def price_today(
    reading: IntradayReading, benchmark: IntradayReading | None, *, is_benchmark: bool = False
) -> PriceToday:
    """`benchmark` is the benchmark's reading of the same mark, None when it has none."""
    against: float | Gap | None = None
    if not is_benchmark:
        against = Gap(Missing.NO_BENCHMARK_READING) if benchmark is None else _change(benchmark)
    return PriceToday(_change(reading), against)


def _restated(reading: IntradayReading, stock: Sequence[StoredDailyBar], previous_session: date) -> bool:
    """Whether the reading's previous close and the stored bar of that session differ by a
    split ratio: a split since the bars were stored, which their volumes do not know of."""
    stored = next((bar.close for bar in stock if bar.session_date == previous_session), None)
    if stored is None or reading.previous_close is None:
        return False
    return split_factor(stored, reading.previous_close) is not None


def volume_today(
    reading: IntradayReading,
    stock: Sequence[StoredDailyBar],
    benchmark: Sequence[StoredDailyBar],
    *,
    day: date,
    previous_session: date,
    elapsed: float,
    curve: Sequence[tuple[float, float]],
) -> VolumeToday:
    """The reading's volume so far against its normal by then. `day` is the reading's session
    and `elapsed` the share of it that had passed at the reading."""
    if reading.suspected_split or _restated(reading, stock, previous_session):
        return VolumeToday(reading.volume, Gap(Missing.SUSPECTED_SPLIT))
    normal = normal_volume_before(stock, benchmark, day)
    if not isinstance(normal, Gap):
        normal = normal * share_traded(curve, elapsed) if curve else Gap(Missing.NO_VOLUME_CURVE)
    return VolumeToday(reading.volume, normal)
