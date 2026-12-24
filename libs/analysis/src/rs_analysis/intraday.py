"""An intraday reading's maths: what a stock is doing in one session, pure and deterministic.

- The price change is from the previous close the reading carries, beside the benchmark's
  at the same mark.
- Normal volume by a time of day is the stock's normal full-day volume times the share of a
  day's volume the market has usually traded by then. The share comes from a curve,
  indexed by the share of the session elapsed, so that half days work. Judging takes one
  curve for every stock; only the line shown on a small stock takes that size's own.

A number that cannot be computed is a Gap that says why.
"""

from collections.abc import Sequence
from dataclasses import dataclass
from datetime import date, datetime, timedelta

import numpy as np

from rs_analysis.outcomes import usable
from rs_analysis.price import Gap, Missing, normal_volume_before
from rs_domain import IntradayReading, StoredDailyBar

# (share of the session elapsed, share of the day's volume traded by then), in order, as the
# volume probe's summary prints it: one point per 15-minute mark of a full session.
# Measured over 180 sessions, 2026-04-07 to 2026-12-22, on 53,039 stock-days of 300 stocks
# trading $1M a day and over. Each stock-day's five-minute bars (pre-market, regular hours and
# the bar that starts at the close) are scaled to its daily bar, so the curve holds for live
# quotes and for scaled backfilled readings alike. Every hit is judged on this one, whatever
# the stock's size.
# The last step is big because a reading at the close holds the closing auction, which is
# printed at the close itself: it takes the curve from about two thirds to the whole day.
VOLUME_CURVE: tuple[tuple[float, float], ...] = (
    (0.0385, 0.0460), (0.0769, 0.0770), (0.1154, 0.1090), (0.1538, 0.1380),
    (0.1923, 0.1660), (0.2308, 0.1910), (0.2692, 0.2170), (0.3077, 0.2410),
    (0.3462, 0.2640), (0.3846, 0.2860), (0.4231, 0.3080), (0.4615, 0.3290),
    (0.5000, 0.3490), (0.5385, 0.3680), (0.5769, 0.3880), (0.6154, 0.4080),
    (0.6538, 0.4290), (0.6923, 0.4490), (0.7308, 0.4710), (0.7692, 0.4930),
    (0.8077, 0.5150), (0.8462, 0.5400), (0.8846, 0.5690), (0.9231, 0.6010),
    (0.9615, 0.6460), (1.0000, 1.0000),
)

# Stocks trading under SMALL_STOCK_DOLLAR_VOLUME a day trade earlier in the day, so on the curve
# above their volume would read about 45% high. This one is measured on them alone (the same
# sessions, 15,772 stock-days of 100 stocks, the same way), for showing their volume; nothing
# is judged on it.
SMALL_STOCK_VOLUME_CURVE: tuple[tuple[float, float], ...] = (
    (0.0385, 0.0680), (0.0769, 0.1140), (0.1154, 0.1610), (0.1538, 0.2050),
    (0.1923, 0.2480), (0.2308, 0.2920), (0.2692, 0.3330), (0.3077, 0.3700),
    (0.3462, 0.4100), (0.3846, 0.4480), (0.4231, 0.4830), (0.4615, 0.5200),
    (0.5000, 0.5510), (0.5385, 0.5830), (0.5769, 0.6130), (0.6154, 0.6430),
    (0.6538, 0.6710), (0.6923, 0.7010), (0.7308, 0.7300), (0.7692, 0.7590),
    (0.8077, 0.7860), (0.8462, 0.8180), (0.8846, 0.8490), (0.9231, 0.8820),
    (0.9615, 0.9190), (1.0000, 1.0000),
)
# The size group the two curves were measured apart at: normal volume times the last close.
# Not the Trigger's floor, which is a setting and may move.
SMALL_STOCK_DOLLAR_VOLUME = 1_000_000.0

# A reading older than this while the market is open is labelled old.
STALE_AFTER = timedelta(minutes=30)

# How far the previous close a reading carries may be from the stored close of the same
# session before the two are taken to be on different bases: a split of any ratio that one
# knows of and the other does not. How closely Schwab's previous close matches its daily bar
# has not been measured, so this is kept tight: still more than a cent's rounding on a price
# from 50 cents up, and more than an ordinary quarterly dividend.
SAME_CLOSE_WITHIN = 0.02
# With the bar of the session before not stored there is only an older close to compare,
# which real price moves separate from the previous close too, so more is allowed: less than
# the 25% of a 5-for-4 split, though a smaller one goes unseen.
OLDER_CLOSE_WITHIN = 0.2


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


def further_apart(first: float, second: float, within: float) -> bool:
    """Whether two prices differ by more than the share `within`, whichever is the larger."""
    return max(first / second, second / first) > 1.0 + within


def basis_gap(
    reading: IntradayReading, previous_close: float | None, latest_close: float | None
) -> Missing | None:
    """Why the reading's volume cannot be set beside the stored daily bars', or None when
    nothing says it cannot. `previous_close` is the stored close of the session before the
    reading's, None when that bar is not stored, and `latest_close` the latest one stored
    before the reading's session, None without any."""
    if reading.suspected_split:
        return Missing.SUSPECTED_SPLIT
    if reading.judged_volume is None:
        return Missing.NO_SCALE_FACTOR
    # Without its own previous close nothing says which basis the reading is on.
    if reading.previous_close is None or not usable(reading.previous_close):
        return Missing.NO_PREVIOUS_CLOSE
    stored, within = (
        (latest_close, OLDER_CLOSE_WITHIN) if previous_close is None else (previous_close, SAME_CLOSE_WITHIN)
    )
    # No stored close means no bars, so there is no normal to compare with either.
    if stored is None:
        return None
    return Missing.SUSPECTED_SPLIT if further_apart(reading.previous_close, stored, within) else None


def volume_today(
    reading: IntradayReading,
    stock: Sequence[StoredDailyBar],
    benchmark: Sequence[StoredDailyBar],
    *,
    day: date,
    previous_session: date,
    elapsed: float,
    curve: Sequence[tuple[float, float]],
    small_stock_curve: Sequence[tuple[float, float]] = (),
) -> VolumeToday:
    """The reading's volume so far against its normal by then. `day` is the reading's session
    and `elapsed` the share of it that had passed at the reading. `small_stock_curve`, when
    given, stands in for `curve` on a stock trading under SMALL_STOCK_DOLLAR_VOLUME a day."""
    closes = {bar.session_date: bar.close for bar in stock if bar.session_date < day}
    latest = closes[max(closes)] if closes else None
    why = basis_gap(reading, closes.get(previous_session), latest)
    # A reading that cannot be judged still says what its source counted.
    volume = reading.volume if reading.judged_volume is None else reading.judged_volume
    normal = normal_volume_before(stock, benchmark, day)
    # A split is named over any other reason; a missing previous close only when there is a
    # normal it keeps back.
    if why is Missing.SUSPECTED_SPLIT or (why and not isinstance(normal, Gap)):
        return VolumeToday(volume, Gap(why))
    if not isinstance(normal, Gap):
        # With a normal there are bars before `day`, so `latest` is their last close.
        if small_stock_curve and latest is not None and normal * latest < SMALL_STOCK_DOLLAR_VOLUME:
            curve = small_stock_curve
        normal = normal * share_traded(curve, elapsed) if curve else Gap(Missing.NO_VOLUME_CURVE)
    return VolumeToday(volume, normal)
