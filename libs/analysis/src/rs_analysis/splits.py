"""The signs that a stock has split, and the ratio of one.

A live price is judged against the close stored for the session before, by two signs that each
stand alone; a split's exact ratio is read from two split-adjusted histories of the same
sessions, the stored one and a fresh one.
"""

from dataclasses import dataclass
from enum import StrEnum

from rs_analysis.outcomes import SPLIT_TOLERANCE, usable

# Two closes of one session may differ this much (a fraction of the newer one) and still be the
# same close. Vendor corrections to a settled close are cents; the smallest split anyone would
# call one (5-for-4) moves it by 20 percent, so 1 percent sits well clear of both.
CLOSE_TOLERANCE = 0.01


@dataclass(frozen=True)
class SplitRatio:
    """`old_shares` become `new_shares`."""

    new_shares: int
    old_shares: int


def split_ratio(shares_per_share: float, tolerance: float) -> SplitRatio | None:
    """The split that gives about `shares_per_share` new shares for an old one: any whole
    number either way, or 3-for-2 either way. None when there is none within `tolerance`, a
    fraction of the ratio."""
    if not usable(shares_per_share):
        return None
    forward = shares_per_share >= 1
    size = shares_per_share if forward else 1 / shares_per_share
    for more, fewer in ((3, 2), (round(size), 1)):
        if more > fewer and abs(size * fewer / more - 1) <= tolerance:
            return SplitRatio(more, fewer) if forward else SplitRatio(fewer, more)
    return None


class SplitSign(StrEnum):
    PREVIOUS_CLOSE = "previous_close"  # the vendor's previous close is a split ratio off the stored one
    PRICE_RATIO = "price_ratio"  # the price is about a whole-number ratio off the stored close


def split_signs(price: float, previous_close: float | None, stored_close: float) -> frozenset[SplitSign]:
    """What suggests a split: `price` and the vendor's `previous_close` against `stored_close`,
    the close stored for the session before.

    The previous close counts only when it differs by a ratio a split is corrected for: nothing
    says the vendor's one agrees closely with the stored one. The price counts only at a whole
    number, since a stock often enough just moves by half.
    """
    signs = set()
    if (
        previous_close is not None
        and usable(previous_close)
        and split_ratio(stored_close / previous_close, SPLIT_TOLERANCE) is not None
    ):
        signs.add(SplitSign.PREVIOUS_CLOSE)
    # For a vendor that leaves its previous close as it was on the morning of a split.
    if usable(price):
        ratio = split_ratio(stored_close / price, SPLIT_TOLERANCE)
        if ratio is not None and 1 in (ratio.new_shares, ratio.old_shares):
            signs.add(SplitSign.PRICE_RATIO)
    return frozenset(signs)
