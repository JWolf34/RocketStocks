"""A Report's past hits, pure and deterministic: a stock's cases of one Trigger, one
per Eastern day, with each one's excess move at every horizon.

A case comes from the stored Outcomes of the rule version most recently measured, or from
a posted Alert or reply the nightly job has yet to measure. A move without an Outcome is due until
a run that could measure it has finished, and not available after that. The benchmark's
stored sessions are the session calendar, and its bar's fetch time says which runs had it.
"""

from collections.abc import Collection, Mapping, Sequence
from dataclasses import dataclass
from datetime import date, datetime, time, timedelta
from enum import StrEnum

from rs_analysis.outcomes import HORIZONS, SessionGrid
from rs_analysis.popularity import Normal
from rs_analysis.volume_surge import volume_kind
from rs_domain import (
    EASTERN,
    POPULARITY_SURGE,
    VOLUME_SURGE,
    Announcement,
    Outcome,
    StoredDailyBar,
    TrackRecord,
    VolumeKind,
)

# A session beginning after a case is its entry: the exchange opens at this Eastern time.
_SESSION_OPENS = time(9, 30)

# Calendar days either side of a surge that a graph of its mentions covers.
AROUND_DAYS = 7

# The kinds each Trigger keeps a Track record for, "" when it keeps one.
TRACK_RECORD_KINDS: dict[str, tuple[str, ...]] = {POPULARITY_SURGE: ("",), VOLUME_SURGE: tuple(VolumeKind)}


class NoMove(StrEnum):
    DUE = "due"
    NOT_AVAILABLE = "n/a"


@dataclass(frozen=True)
class PastHit:
    trigger: str
    day: date
    case_at: datetime
    # The kind of hit the case is timed by, "" for a Trigger with one Track record.
    kind: str
    # The Trigger posted an Alert on the stock that day.
    posted: bool
    # It posted no Alert but replied in the thread of another Trigger's.
    replied: bool
    # The excess over the benchmark at each of HORIZONS.
    moves: tuple[float | NoMove, ...]


def hit_kind(trigger: str, fired: Collection[str]) -> str:
    """The kind of a hit of `trigger` on which `fired` (sub-rule names) fired."""
    return volume_kind(fired) if trigger == VOLUME_SURGE else ""


def _known(announced: Sequence[Announcement], as_of: datetime) -> list[Announcement]:
    """Those posted by `as_of`, Alerts first and then the earliest hit first: a day's Alert
    speaks for it, whatever also replied, and without one its first reply does."""
    return sorted((a for a in announced if a.posted_at <= as_of), key=lambda a: (a.reply, a.triggered_at))


def announced_kinds(trigger: str, announced: Sequence[Announcement], as_of: datetime) -> set[str]:
    """The kinds `trigger`'s posted Alerts and replies show to have fired by `as_of`, of
    any rule version. Each one counts, also where another of its day times the case."""
    return {hit_kind(trigger, found.fired) for found in _known(announced, as_of)}


def past_hits(
    trigger: str,
    outcomes: Sequence[Outcome],
    announced: Sequence[Announcement],
    benchmark: Sequence[StoredDailyBar],
    *,
    measured: TrackRecord | None,
    as_of: datetime,
) -> tuple[PastHit, ...]:
    """The stock's cases of `trigger` up to `as_of`, newest first. `measured` is a row of
    the Track record most recently computed (None when nothing has been measured) and
    `outcomes` are that rule version's; `announced` are the Trigger's posted Alerts and
    replies; `benchmark` holds its bars known at `as_of`.

    An Outcome counts only when its exit bar had been fetched by `as_of`: the job rewrites
    its rows every night, so a later run's measurements must not reach an earlier Report.

    An Alert or reply is a case of its own when it is of the measured version or newer than
    the measurement; one of any version marks the case of its day. An Alert times its case
    when it posted, and a reply at its hit, as the nightly job does."""
    fetched = {bar.session_date: bar.fetched_at for bar in benchmark}
    outcomes = [o for o in outcomes if o.exit_session in fetched and fetched[o.exit_session] <= as_of]
    cases = {outcome.day: (outcome.case_at, outcome.kind) for outcome in outcomes}
    announced = _known(announced, as_of)
    for found in announced:
        if (
            measured is None
            or found.rule_version == measured.rule_version
            or found.triggered_at > measured.computed_at
        ):
            at = found.triggered_at if found.reply else found.posted_at
            cases.setdefault(found.day, (at, hit_kind(trigger, found.fired)))

    by_horizon = {(outcome.day, outcome.horizon): outcome for outcome in outcomes}
    posted = {found.day for found in announced if not found.reply}
    replied = {found.day for found in announced if found.reply} - posted
    sessions = tuple(sorted(fetched))
    grid = SessionGrid(sessions, tuple(datetime.combine(day, _SESSION_OPENS, EASTERN) for day in sessions))

    def move(day: date, horizon: int) -> float | NoMove:
        outcome = by_horizon.get((day, horizon))
        if outcome is not None:
            return outcome.excess_return
        entry = grid.entry_index(cases[day][0])
        exit_ = None if entry is None else entry + horizon - 1
        known = None if exit_ is None or exit_ >= len(sessions) else fetched[sessions[exit_]]
        if known is None or known > as_of or measured is None or known > measured.computed_at:
            return NoMove.DUE
        return NoMove.NOT_AVAILABLE

    return tuple(
        PastHit(
            trigger,
            day,
            case_at,
            kind,
            day in posted,
            day in replied,
            tuple(move(day, horizon) for horizon in HORIZONS),
        )
        for day, (case_at, kind) in sorted(cases.items(), reverse=True)
        if case_at <= as_of
    )


@dataclass(frozen=True)
class SurgeCase:
    """One past surge as a graph draws it."""

    hit: PastHit
    # The mentions of its Baseline; None with too few polls before it to say.
    normal: int | None
    # Each day's mentions as a multiple of `normal`, from AROUND_DAYS before the surge's day
    # to AROUND_DAYS after. None for a day with no poll or still to come, and throughout
    # without a normal to hold them against.
    multiples: tuple[float | None, ...]


def surge_case(hit: PastHit, highs: Mapping[date, int], normal: Normal | None) -> SurgeCase:
    """`highs` holds the stock's highest mentions on each polled day around the hit, and
    `normal` the Baseline of its day."""
    mentions = None if normal is None else normal.mentions
    days = (hit.day + timedelta(days=n) for n in range(-AROUND_DAYS, AROUND_DAYS + 1))
    return SurgeCase(
        hit,
        mentions,
        tuple(highs[day] / mentions if mentions and day in highs else None for day in days),
    )
