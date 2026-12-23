"""What a run asks Schwab for and when, what it records, and how it stops and resumes."""

from dataclasses import replace
from datetime import timedelta

import pytest

from rs_ingest.tools.volume_probe.runner import NO_SESSION_BAR, ProbeStopped
from rs_sources.schwab import TokenMissingError

COMPARED = ("SPY", "TINY", "SMALL", "MID.A", "BIG")
DAY = "2026-10-28"


def keys(harness) -> list[str]:
    return [record.key for record in harness.out.records]


async def test_a_run_through_a_session_and_past_its_close_captures_everything(harness, at):
    await harness.run()

    plan = harness.out.load_plan()
    assert plan.sample == {
        "under $1M": ("TINY",),
        "$1M to $10M": ("SMALL",),
        "$10M to $100M": ("MID.A",),
        "$100M and over": ("BIG",),
    }
    captured = set(keys(harness))
    assert {"batch/100", "batch/200", "batch/250"} <= captured
    assert {f"history/{symbol}" for symbol in ("SPY", "TINY", "SMALL", "MID.A", "BIG")} <= captured
    assert {f"older/{symbol}" for symbol in COMPARED} <= captured
    assert {f"{DAY}/{call}" for call in ("round/01/quote", "close/quote", "evening/quote")} <= captured
    assert {f"{DAY}/round/01/bars/{symbol}" for symbol in COMPARED} <= captured
    assert {f"{DAY}/after/{kind}/{symbol}" for kind in ("bars", "daily") for symbol in COMPARED} <= captured
    assert len(keys(harness)) == len(captured)  # nothing was asked twice
    assert all(record.ok for record in harness.out.records if record.key != "batch/250")


async def test_live_quotes_are_half_hourly_and_their_bars_are_fetched_after_them(harness, at):
    await harness.run()

    records = {record.key: record for record in harness.out.records}
    rounds = sorted(key for key in records if "/round/" in key and key.endswith("/quote"))
    times = [records[key].at for key in rounds]
    assert len(rounds) >= 10
    assert times[-1] <= at(15, 50).isoformat()
    for key in rounds:
        bars = records[key.replace("quote", "bars/BIG")]
        assert bars.at >= (at.parse(records[key].at) + timedelta(minutes=6)).isoformat()
    assert at(16, 1).isoformat() <= records[f"{DAY}/close/quote"].at <= at(16, 11).isoformat()
    assert records[f"{DAY}/evening/quote"].at >= at(20, 5).isoformat()
    # The bars of the whole day wait for the next morning, clear of ingest's nightly passes.
    after = [record.at for key, record in records.items() if "/after/" in key]
    morning = at(4, 5) + timedelta(days=1)
    assert morning.isoformat() <= min(after) and max(after) < (morning + timedelta(hours=3)).isoformat()


async def test_class_shares_are_asked_in_schwabs_spelling(harness):
    await harness.run()

    asked = {call.symbol for call in harness.schwab.calls if call.kind != "quotes"}
    assert "MID/A" in asked and "MID.A" not in asked


async def test_the_quote_ladder_stops_at_the_first_refusal(harness):
    harness.schwab.quote_limit = 100

    await harness.run()

    assert [key for key in keys(harness) if key.startswith("batch/")] == ["batch/100", "batch/200"]


async def test_calls_keep_to_the_probes_own_rate(harness):
    await harness.run()

    made = sorted(call.at for call in harness.schwab.calls)
    assert all(later - earlier >= timedelta(seconds=3) for earlier, later in zip(made, made[1:], strict=False))


async def test_a_stopped_run_resumes_without_asking_again(harness):
    harness.schwab.die_on_call = 12
    with pytest.raises(harness.ProcessDied):
        await harness.run()
    before = keys(harness)

    harness.schwab.die_on_call = None
    await harness.run()

    assert keys(harness)[: len(before)] == before
    assert len(keys(harness)) == len(set(keys(harness)))
    assert f"{DAY}/after/daily/BIG" in keys(harness)


async def test_a_dead_token_stops_the_run_and_the_same_command_picks_it_up(harness):
    harness.client_error = TokenMissingError("none")
    with pytest.raises(ProbeStopped, match="sign in again"):
        await harness.run()
    assert keys(harness) == []

    harness.client_error = None
    await harness.run()

    assert "batch/100" in keys(harness)


async def test_a_failed_call_is_made_once_more_and_left_to_the_next_run(harness, response):
    harness.schwab.fail = lambda call: response(502, {}) if call.symbol == "BIG" else None

    await harness.run()

    assert [call.kind for call in harness.schwab.calls if call.symbol == "BIG"][:2] == ["daily", "daily"]
    assert harness.out.latest("daily/BIG").status == 502
    assert harness.out.latest("daily/BIG").terminal is False


async def test_a_long_row_of_failures_stops_the_run(harness, response):
    harness.schwab.fail = lambda call: response(503, {})
    harness.out.save_plan(replace(harness.plan(), pool=tuple(f"P{n:02d}" for n in range(30))))

    with pytest.raises(ProbeStopped, match="in a row"):
        await harness.run()


async def test_a_daily_bar_that_is_late_is_asked_for_again(harness):
    harness.schwab.daily_bar_from = timedelta(hours=13)

    await harness.run()

    asked = [record for record in harness.out.records if record.key == f"{DAY}/after/daily/BIG"]
    assert [record.detail for record in asked[:-1]] == [NO_SESSION_BAR] * (len(asked) - 1)
    assert len(asked) > 1 and asked[-1].ok


async def test_a_run_restarted_the_next_day_takes_no_quote_for_the_session_that_is_over(harness, at):
    harness.schwab.die_on_call = 5
    with pytest.raises(harness.ProcessDied):
        await harness.run()
    harness.schwab.die_on_call = None
    harness.clock._now = at(9) + timedelta(days=1)

    await harness.run()

    assert not [key for key in keys(harness) if key.endswith("/quote")]
    assert f"{DAY}/after/daily/BIG" in keys(harness)
