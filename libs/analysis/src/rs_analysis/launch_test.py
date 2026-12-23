"""The launch test of one kind of hit at one horizon: after the hit, did more of the cases move
2x typical or more than the same stocks ordinarily do, by more than chance?

The difference is the mean, over the cases with a move size, of whether the case moved that
much less its own stock's ordinary share. Its 95% interval comes from resampling whole days,
since stocks hit on one day move together. Pure and deterministic: the resampling is seeded.
"""

from collections.abc import Sequence
from dataclasses import dataclass
from datetime import date
from statistics import fmean

import numpy as np

from rs_domain import TOO_FEW_CASES_BELOW

RESAMPLES = 10_000
_SEED = 0


@dataclass(frozen=True)
class CaseMove:
    """One case at one horizon: the day it hit, whether it moved 2x typical or more, and
    the share of its stock's own windows that do."""

    day: date
    big: bool
    ordinary: float


@dataclass(frozen=True)
class Comparison:
    """`share` and `ordinary` are None without a case; `low` and `high` bound the difference
    between them, None with fewer than two days to resample."""

    cases: int
    share: float | None = None
    ordinary: float | None = None
    low: float | None = None
    high: float | None = None

    @property
    def too_few_cases(self) -> bool:
        return self.cases < TOO_FEW_CASES_BELOW

    @property
    def passed(self) -> bool:
        return not self.too_few_cases and self.low is not None and self.low > 0


def compare_with_ordinary(moves: Sequence[CaseMove]) -> Comparison:
    if not moves:
        return Comparison(cases=0)
    share, ordinary = fmean(m.big for m in moves), fmean(m.ordinary for m in moves)
    by_day: dict[date, list[float]] = {}
    for move in sorted(moves, key=lambda m: m.day):
        by_day.setdefault(move.day, []).append(move.big - move.ordinary)
    if len(by_day) < 2:
        return Comparison(len(moves), share, ordinary)
    sums = np.array([sum(values) for values in by_day.values()])
    counts = np.array([len(values) for values in by_day.values()])
    drawn = np.random.default_rng(_SEED).integers(0, len(sums), size=(RESAMPLES, len(sums)))
    differences = sums[drawn].sum(axis=1) / counts[drawn].sum(axis=1)
    low, high = np.percentile(differences, (2.5, 97.5))
    return Comparison(len(moves), share, ordinary, float(low), float(high))
