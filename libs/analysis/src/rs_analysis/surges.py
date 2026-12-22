"""A Report's past surges, pure and deterministic: a stock's cases of one Trigger, one
per Eastern day, with each one's excess move at every horizon.

A case comes from the stored Outcomes of the rule version most recently measured, or from
a posted Alert the nightly job has yet to measure. A move without an Outcome is due until
a run that could measure it has finished, and not available after that. The benchmark's
stored sessions are the session calendar, and its bar's fetch time says which runs had it.
"""

from collections.abc import Sequence
from dataclasses import dataclass
from datetime import date, datetime, time
from enum import StrEnum

from rs_analysis.outcomes import HORIZONS, SessionGrid
from rs_domain import EASTERN, Outcome, PostedAlert, StoredDailyBar, TrackRecord

# A session beginning after a case is its entry: the exchange opens at this Eastern time.
_SESSION_OPENS = time(9, 30)


class NoMove(StrEnum):
    DUE = "due"
    NOT_AVAILABLE = "n/a"


@dataclass(frozen=True)
class Surge:
    day: date
    posted: bool
    # The excess over the benchmark at each of HORIZONS.
    moves: tuple[float | NoMove, ...]


def past_surges(
    outcomes: Sequence[Outcome],
    alerts: Sequence[PostedAlert],
    benchmark: Sequence[StoredDailyBar],
    *,
    measured: TrackRecord | None,
    as_of: datetime,
) -> tuple[Surge, ...]:
    """The stock's cases up to `as_of`, newest first. `measured` is a row of the Track
    record most recently computed (None when nothing has been measured) and `outcomes`
    are that rule version's; `alerts` are every posted one; `benchmark` holds its bars
    known at `as_of`.

    An Outcome counts only when its exit bar had been fetched by `as_of`: the job rewrites
    its rows every night, so a later run's measurements must not reach an earlier Report.

    An Alert is a case of its own when it is of the measured version or newer than the
    measurement; one of any version marks the case of its day as posted."""
    fetched = {bar.session_date: bar.fetched_at for bar in benchmark}
    outcomes = [o for o in outcomes if o.exit_session in fetched and fetched[o.exit_session] <= as_of]
    case_at = {outcome.day: outcome.case_at for outcome in outcomes}
    for alert in alerts:
        if measured is None or alert.rule_version == measured.rule_version or alert.triggered_at > measured.computed_at:
            case_at.setdefault(alert.day, alert.posted_at)

    by_horizon = {(outcome.day, outcome.horizon): outcome for outcome in outcomes}
    posted = {alert.day for alert in alerts}
    sessions = tuple(sorted(fetched))
    grid = SessionGrid(sessions, tuple(datetime.combine(day, _SESSION_OPENS, EASTERN) for day in sessions))

    def move(day: date, horizon: int) -> float | NoMove:
        outcome = by_horizon.get((day, horizon))
        if outcome is not None:
            return outcome.excess_return
        entry = grid.entry_index(case_at[day])
        exit_ = None if entry is None else entry + horizon - 1
        known = None if exit_ is None or exit_ >= len(sessions) else fetched[sessions[exit_]]
        if known is None or known > as_of or measured is None or known > measured.computed_at:
            return NoMove.DUE
        return NoMove.NOT_AVAILABLE

    return tuple(
        Surge(day, day in posted, tuple(move(day, horizon) for horizon in HORIZONS))
        for day in sorted(case_at, reverse=True)
        if case_at[day] <= as_of
    )
