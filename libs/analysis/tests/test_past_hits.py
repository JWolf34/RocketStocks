from datetime import UTC, date, datetime, timedelta

import pytest

from rs_analysis.past_hits import (
    AROUND_DAYS,
    NoMove,
    announced_kinds,
    past_hits,
    surge_case,
)
from rs_analysis.popularity import Normal
from rs_domain import Announcement, Outcome, StoredDailyBar, TrackRecord

DUE, NA = NoMove.DUE, NoMove.NOT_AVAILABLE
# Sessions Monday 2026-12-07 onwards, each bar fetched that evening (23:00 UTC).
SESSIONS = [date(2026, 12, d) for d in (7, 8, 9, 10, 11, 14, 15, 16, 17, 18)]
NOW = datetime(2026, 12, 21, 15, 0, tzinfo=UTC)


def fetched(day: date) -> datetime:
    return datetime(day.year, day.month, day.day, 23, 0, tzinfo=UTC)


BENCH = [
    StoredDailyBar(
        symbol="SPY", session_date=day, open=1, high=1, low=1, close=1, volume=1, fetched_at=fetched(day), adjusted=True
    )
    for day in SESSIONS
]


def at(day: date, hour: int = 16, minute: int = 0) -> datetime:
    return datetime(day.year, day.month, day.day, hour, minute, tzinfo=UTC)


def outcome(day: date, horizon: int, excess: float, exit_session: date) -> Outcome:
    return Outcome(
        trigger="popularity_surge", rule_version="2", symbol="ABCD", day=day, horizon=horizon,
        case_at=at(day), hit_at=at(day), live=True, entry_session=day, exit_session=exit_session,
        stock_return=excess, benchmark_return=0.0, excess_return=excess,
    )


def alert(day: date, version: str = "2", posted_at: datetime | None = None, **overrides) -> Announcement:
    moment = posted_at or at(day)
    values = {"day": day, "rule_version": version, "triggered_at": moment, "posted_at": moment} | overrides
    return Announcement(**values)


def hits(outcomes=(), announced=(), *, computed=SESSIONS[-1], as_of=NOW, trigger="popularity_surge"):
    measured = None
    if computed is not None:
        measured = TrackRecord(
            trigger="popularity_surge", rule_version="2", horizon=1,
            computed_at=fetched(computed) + timedelta(hours=1), cases=0, live_cases=0, outcomes=0,
        )
    return past_hits(trigger, outcomes, announced, BENCH, measured=measured, as_of=as_of)


def test_cases_are_newest_first_one_per_day_and_marked_when_posted():
    found = hits(
        [outcome(date(2026, 12, 7), 1, 0.02, date(2026, 12, 8)), outcome(date(2026, 12, 9), 1, -0.01, date(2026, 12, 10))],
        [alert(date(2026, 12, 9))],
    )

    assert [(s.day.day, s.posted) for s in found] == [(9, True), (7, False)]
    assert [s.moves[0] for s in found] == [-0.01, 0.02]


def test_a_move_is_due_until_a_run_had_its_exit_bar_and_not_available_after():
    # Posted Monday 14 at 11:00 ET: entry Tuesday 15, so 1 day ends the 15th, 5 days the 21st.
    (found,) = hits(announced=[alert(date(2026, 12, 14))], computed=date(2026, 12, 15))
    assert found.moves == (NA, DUE, DUE)

    (found,) = hits(announced=[alert(date(2026, 12, 14))], computed=date(2026, 12, 14))
    assert found.moves == (DUE, DUE, DUE)

    (found,) = hits(announced=[alert(date(2026, 12, 14))], computed=None)
    assert found.moves == (DUE, DUE, DUE)


def test_a_case_before_the_open_enters_that_day():
    # 09:00 ET on the 18th, the last session: it enters that day. At 09:30 it enters the next.
    early = alert(date(2026, 12, 18), posted_at=at(date(2026, 12, 18), 14, 0))
    late = alert(date(2026, 12, 18), posted_at=at(date(2026, 12, 18), 14, 30))

    assert hits(announced=[early])[0].moves == (NA, DUE, DUE)
    assert hits(announced=[late])[0].moves == (DUE, DUE, DUE)


def test_an_older_versions_alert_is_no_case_once_a_newer_version_is_measured():
    old = alert(date(2026, 12, 7), version="1")
    new = alert(date(2026, 12, 21), version="3", posted_at=at(date(2026, 12, 21), 14))  # fired since the last run

    assert [s.day for s in hits(announced=[old, new])] == [date(2026, 12, 21)]
    # It still marks a measured version's case of its day as posted.
    (found,) = hits([outcome(date(2026, 12, 7), 1, 0.02, date(2026, 12, 8))], [old])
    assert found.posted is True


def test_nothing_after_the_as_of_time_is_a_case():
    found = hits(announced=[alert(date(2026, 12, 14)), alert(date(2026, 12, 21))], as_of=at(date(2026, 12, 15)))

    assert [s.day for s in found] == [date(2026, 12, 14)]


def test_a_later_runs_outcomes_do_not_reach_an_earlier_as_of_time():
    # The 7th's 1 day exit was fetched on the 8th; its 5 day exit and the 11th's case came later.
    later = [
        outcome(date(2026, 12, 7), 1, 0.02, date(2026, 12, 8)),
        outcome(date(2026, 12, 7), 5, 0.05, date(2026, 12, 11)),
        outcome(date(2026, 12, 10), 1, 0.01, date(2026, 12, 11)),
    ]

    (found,) = hits(later, as_of=at(date(2026, 12, 10)))

    assert (found.day, found.moves) == (date(2026, 12, 7), (0.02, DUE, DUE))


def test_a_hit_that_only_replied_is_a_case_of_its_own_timed_at_its_hit():
    # 09:00 ET on the 18th, posted after the open: timed at the hit it enters that day.
    hit = at(date(2026, 12, 18), 14, 0)
    reply = alert(date(2026, 12, 18), triggered_at=hit, posted_at=hit + timedelta(hours=1), reply=True)

    (found,) = hits(announced=[reply])

    assert (found.posted, found.replied, found.case_at) == (False, True, hit)
    assert found.moves == (NA, DUE, DUE)
    # One not yet posted at the as-of time is not known there.
    assert hits(announced=[reply], as_of=hit) == ()


def test_the_days_alert_times_the_case_and_marks_it_over_any_reply():
    day = date(2026, 12, 14)
    reply = alert(day, posted_at=at(day, 15), reply=True, fired=("unusual_volume", "price_move"))
    posted = alert(day, posted_at=at(day, 17), fired=("unusual_volume",))

    (found,) = hits(announced=[reply, posted], trigger="volume_surge")

    assert (found.posted, found.replied, found.case_at, found.kind) == (True, False, at(day, 17), "volume_only")


def test_without_an_alert_the_days_first_reply_times_the_case_and_names_its_kind():
    day = date(2026, 12, 14)
    first = alert(day, posted_at=at(day, 15), reply=True, fired=("unusual_volume",))
    later = alert(day, posted_at=at(day, 17), reply=True, fired=("unusual_volume", "price_move"))

    for announced in ([first, later], [later, first]):
        (found,) = hits(announced=announced, trigger="volume_surge")

        assert (found.case_at, found.kind) == (at(day, 15), "volume_only")


def test_every_kind_an_alert_or_reply_named_has_fired_whichever_times_the_case():
    day = date(2026, 12, 14)
    posted = alert(day, posted_at=at(day, 15), fired=("unusual_volume",))
    reply = alert(day, posted_at=at(day, 17), reply=True, fired=("unusual_volume", "price_move"))

    assert announced_kinds("volume_surge", [posted, reply], NOW) == {"volume_only", "price_move"}
    # One not yet posted at the as-of time has not fired there.
    assert announced_kinds("volume_surge", [posted, reply], at(day, 16)) == {"volume_only"}


def test_a_measured_case_keeps_the_kind_of_its_outcomes():
    measured = outcome(date(2026, 12, 7), 1, 0.02, date(2026, 12, 8)).model_copy(update={"kind": "price_move"})

    (found,) = hits([measured], [alert(date(2026, 12, 7), fired=("unusual_volume",))], trigger="volume_surge")

    assert found.kind == "price_move"


def test_the_mentions_around_a_surge_are_multiples_of_its_normal_with_gaps_where_none_was_polled():
    (hit,) = hits(announced=[alert(SESSIONS[0])])
    highs = {hit.day - timedelta(days=AROUND_DAYS): 0, hit.day: 300, hit.day + timedelta(days=AROUND_DAYS): 90,
             hit.day + timedelta(days=AROUND_DAYS + 1): 600}

    case = surge_case(hit, highs, Normal(mentions=60, rank=85))

    assert case.hit == hit and case.normal == 60
    assert case.multiples == (0.0, *[None] * 6, 5.0, *[None] * 6, 1.5)


@pytest.mark.parametrize("normal", [None, Normal(mentions=0, rank=500)])
def test_a_surge_with_no_normal_has_no_multiple(normal):
    (hit,) = hits(announced=[alert(SESSIONS[0])])

    case = surge_case(hit, {hit.day: 300}, normal)

    assert case.multiples == (None,) * (2 * AROUND_DAYS + 1)
