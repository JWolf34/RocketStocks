from datetime import date, timedelta

from rs_analysis.launch_test import CaseMove, compare_with_ordinary

FIRST = date(2026, 7, 6)


def days(count: int, big_a_day: int, a_day: int, ordinary: float = 0.05) -> list[CaseMove]:
    """`a_day` cases on each of `count` days, `big_a_day` of them big."""
    return [
        CaseMove(FIRST + timedelta(days=day), case < big_a_day, ordinary)
        for day in range(count)
        for case in range(a_day)
    ]


def test_a_share_well_above_ordinary_passes():
    found = compare_with_ordinary(days(20, 2, 5))

    assert (found.cases, found.share, found.ordinary) == (100, 0.4, 0.05)
    # Every day is alike, so resampling days cannot move the difference.
    assert found.low == found.high == 0.35
    assert found.passed


def test_the_interval_is_resampled_by_day_not_by_case():
    # 20 cases that moved big, all on 2 of 20 days: a tenth of the cases, over an ordinary 2%.
    clustered = days(2, 10, 10, 0.02) + [
        CaseMove(FIRST + timedelta(days=day), False, 0.02) for day in range(2, 20) for _ in range(10)
    ]

    found = compare_with_ordinary(clustered)

    assert found.share == 0.1 and found.low is not None and found.low < 0 < found.high
    assert not found.passed


def test_a_share_no_better_than_ordinary_fails():
    found = compare_with_ordinary(days(20, 0, 5))

    assert found.high is not None and found.high < 0
    assert not found.passed


def test_too_few_cases_or_one_day_cannot_pass():
    few = compare_with_ordinary(days(4, 5, 5))
    one_day = compare_with_ordinary(days(1, 40, 40))

    assert few.too_few_cases and not few.passed
    assert (one_day.low, one_day.high, one_day.passed) == (None, None, False)
    assert compare_with_ordinary([]) == compare_with_ordinary([])
    assert compare_with_ordinary([]).share is None
