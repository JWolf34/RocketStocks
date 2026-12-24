"""The signs of a split, and its ratio."""

import pytest

from rs_analysis.splits import SplitRatio, SplitSign, split_ratio, split_signs


@pytest.mark.parametrize(
    ("shares_per_share", "expected"),
    [
        (2.0, SplitRatio(2, 1)),
        (7.0, SplitRatio(7, 1)),
        (50.0, SplitRatio(50, 1)),
        (1 / 2, SplitRatio(1, 2)),
        (1 / 25, SplitRatio(1, 25)),
        (1.5, SplitRatio(3, 2)),
        (2 / 3, SplitRatio(2, 3)),
        (1.25, None),  # a spin-off's adjustment
        (1.0, None),
        (0.0, None),
        (float("nan"), None),
    ],
)
def test_a_split_is_any_whole_number_or_3_for_2_either_way(shares_per_share, expected):
    assert split_ratio(shares_per_share, 0.01) == expected


@pytest.mark.parametrize(
    ("price", "previous_close", "signs"),
    [
        (100.5, 100.0, set()),
        (100.5, None, set()),
        (100.5, 98.5, set()),
        (100.5, 90.0, set()),
        (100.5, 120.0, set()),
        (66.0, 66.67, {SplitSign.PREVIOUS_CLOSE}),  # a 3-for-2
        (150.0, 150.0, {SplitSign.PREVIOUS_CLOSE}),  # a 2-for-3
        (150.0, 100.0, set()),  # a rise of half
        (67.0, 100.0, set()),  # a fall of a third
        (51.0, 100.0, {SplitSign.PRICE_RATIO}),  # the previous close left as it was
        (980.0, None, {SplitSign.PRICE_RATIO}),  # a 1-for-10
        (50.0, 50.0, {SplitSign.PREVIOUS_CLOSE, SplitSign.PRICE_RATIO}),
        (80.0, 100.0, set()),
    ],
    ids=[
        "a quiet day",
        "no previous close",
        "a small difference",
        "10 percent apart",
        "20 percent apart",
        "3-for-2 previous close",
        "2-for-3 previous close",
        "up by half",
        "down by a third",
        "unadjusted",
        "reverse",
        "both",
        "a fall",
    ],
)
def test_each_sign_stands_alone(price, previous_close, signs):
    assert split_signs(price, previous_close, 100.0) == signs
