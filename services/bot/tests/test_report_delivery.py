"""The Report in every Alert's thread: queued when the Alert is recorded as posted, sent
after every Alert and reply, built as of the Alert's poll, never posted twice and given up
with one Ops ping. The sweep runs over a real migrated database; Discord is faked."""

import asyncio
import threading
from datetime import UTC, date, datetime, timedelta
from types import SimpleNamespace

import discord
import pytest
from sqlalchemy import select, text

import rs_bot.chart
import rs_bot.graphs
from rs_analysis.popularity import MentionDay
from rs_bot.counters import new_counters
from rs_bot.discord_sender import report_nonce
from rs_bot.layout import GRAPH_FAILED, GRAPH_REFUSED, Layout, Row
from rs_bot.render import Post, marked_report_id, marked_row_id, report_marker
from rs_bot.sweep import SweepWorker
from rs_bot.testing import (
    HIT,
    FakeDiscord,
    FixedClock,
    choose_alert_channel,
    refusal,
    sections,
    volume_alert,
    volume_figures,
)
from rs_bot.testing import alert as _alert
from rs_bot.testing import surge_alert as _surge_alert
from rs_bot.tools.stage_alert import stage
from rs_domain import (
    Alert,
    Delivery,
    FactUnavailable,
    IntradayPoll,
    IntradayReading,
    PopularityOrigin,
    PopularitySnapshot,
    PriceMoveFact,
    ReadingOrigin,
    StoredDailyBar,
    SurgeFacts,
    TrackRecord,
)
from rs_observability import HealthTracker, Source
from rs_persistence import (
    AlertRepository,
    DailyBarRepository,
    IntradayRepository,
    PopularityRepository,
    ReportDeliveryRepository,
    ReportDeliveryRow,
    TrackRecordRepository,
)
from rs_sources.calendar import ExchangeCalendar

SOON = HIT + timedelta(minutes=5)


@pytest.fixture(autouse=True)
async def _alert_channel(session_factory) -> None:
    await choose_alert_channel(session_factory)


def _worker(session_factory, fake: FakeDiscord, *, clock: FixedClock | None = None, **overrides) -> SweepWorker:
    options = {
        "sweep_seconds": 60,
        "health": HealthTracker("bot"),
        "counters": new_counters(),
        "retry_gap_seconds": 0,
        "calendar": ExchangeCalendar(),
    } | overrides
    return SweepWorker(session_factory, fake, clock=clock or FixedClock(SOON), **options)


async def _insert(session_factory, *alerts: Alert) -> list[int]:
    async with session_factory() as s:
        ids = [await AlertRepository(s).insert(a) for a in alerts]
        await s.commit()
    return ids


async def _row(session_factory, alert_id: int) -> ReportDeliveryRow | None:
    async with session_factory() as s:
        return await s.scalar(select(ReportDeliveryRow).where(ReportDeliveryRow.alert_id == alert_id))


async def _posted_alert(session_factory, symbol: str = "AAA", *, threaded: bool = True) -> int:
    """An Alert recorded as posted, so its Report is queued and nothing has sent it."""
    (alert_id,) = await _insert(session_factory, _alert(symbol))
    async with session_factory() as s:
        repo = AlertRepository(s)
        await repo.mark_posted(alert_id, 500 + alert_id)
        if threaded:
            await repo.set_thread(alert_id, 500 + alert_id)
        await s.commit()
    return alert_id


async def _mark_sending(session_factory, alert_id: int) -> None:
    async with session_factory() as s:
        assert await ReportDeliveryRepository(s).mark_sending(alert_id)
        await s.commit()


def _planted(fake: FakeDiscord, alert_id: int):
    """The Report a killed process sent for `alert_id` and never recorded."""
    embed = discord.Embed(title="AAA").set_footer(text=report_marker(alert_id))
    return fake.plant(Post(embed), report_nonce(alert_id), where=500 + alert_id)


def _layout_report(alert_id: int) -> Post:
    """A thread Report in the component layout, with next to nothing in it."""
    layout = Layout(
        header="**AAA** Report",
        panel="**AAA**",
        colour=discord.Colour.light_grey(),
        note="note",
        rows=(Row("Popularity", "finding", "text"),),
        as_of=("Report as of now",),
        marker=report_marker(alert_id),
        paper_trade="AAA",
    )
    return Post(layout=layout)


def _panel(report) -> list[str]:
    return report.post.layout.panel.split("\n")


def _marker(report) -> str:
    return report.post.layout.marker


# -- queueing and order ---------------------------------------------------------------------


async def test_each_alert_gets_its_report_in_its_thread_once_and_a_reply_brings_none(session_factory, notices):
    (alert_id,) = await _insert(session_factory, _alert("AAA"))
    fake = FakeDiscord()
    worker = _worker(session_factory, fake)

    await worker.sweep()
    await _insert(session_factory, _alert("AAA").model_copy(update={"reply_to": alert_id}))
    await worker.sweep()
    await worker.sweep()

    (report,) = fake.reports
    (thread_id,) = fake.threads
    assert (report.where, report.nonce, report.mentions_allowed) == (thread_id, f"report-{alert_id}", False)
    assert _marker(report) == f"report for alert #{alert_id}"
    assert report.text.endswith(f" · report for alert #{alert_id}")
    assert (marked_report_id(report.post), marked_row_id(report.post)) == (alert_id, None)
    row = await _row(session_factory, alert_id)
    assert (row.delivery, row.message_id) == (Delivery.POSTED, report.id)
    assert row.sending_at is not None and row.posted_at is not None
    assert worker.counters["reports_posted_total"] == 1
    assert notices == []


async def test_an_alert_posted_before_reports_gets_none(session_factory):
    (alert_id,) = await _insert(session_factory, _alert("AAA"))
    async with session_factory() as s:
        await s.execute(
            text("UPDATE alerts SET delivery = 'posted', posted_at = now(), message_id = 9, thread_id = 9"),
        )
        await s.commit()
    fake = FakeDiscord()

    await _worker(session_factory, fake).sweep()

    assert fake.history == []
    assert await _row(session_factory, alert_id) is None


async def test_every_waiting_alert_and_reply_goes_before_any_report(session_factory):
    (first,) = await _insert(session_factory, _alert("AAA"))
    (reply, second) = await _insert(
        session_factory, _alert("AAA").model_copy(update={"reply_to": first}), _alert("BBB")
    )
    fake = FakeDiscord()

    await _worker(session_factory, fake).sweep()

    assert [m.nonce for m in fake.history] == [first, reply, second, f"report-{first}", f"report-{second}"]


async def test_a_new_wake_ends_the_report_pass_so_the_new_alert_goes_first(session_factory):
    await _insert(session_factory, _alert("AAA"), _alert("BBB"))
    fake = FakeDiscord()
    worker = _worker(session_factory, fake)

    async def wake_on_the_first_report():
        if len(fake.messages) == 2:  # both Alerts are out: this send is a Report
            worker.wake.set()

    fake.before_send = wake_on_the_first_report
    await worker.sweep()
    assert len(fake.reports) == 1

    worker.wake.clear()
    fake.before_send = None
    await worker.sweep()
    assert len(fake.reports) == 2


async def test_a_new_alert_does_not_wait_for_a_report_in_flight(session_factory, notices):
    alert_id = await _posted_alert(session_factory)
    fake = FakeDiscord()
    worker = _worker(session_factory, fake)

    async def hang_while_an_alert_arrives():
        worker.wake.set()
        await asyncio.sleep(3600)

    fake.before_send = hang_while_an_alert_arrives
    async with asyncio.timeout(5):
        await worker.sweep()

    row = await _row(session_factory, alert_id)
    assert (row.delivery, row.post_attempts) == (Delivery.SENDING, 0)  # dropped, not failed
    worker.wake.clear()
    fake.before_send = None
    await worker.sweep()
    assert len(fake.reports) == 1
    assert notices == []


async def test_a_stop_lets_the_report_in_flight_finish(session_factory):
    alert_id = await _posted_alert(session_factory)
    fake = FakeDiscord()
    worker = _worker(session_factory, fake)

    async def stop_mid_send():
        worker.request_stop()
        await asyncio.sleep(0.05)

    fake.before_send = stop_mid_send
    await worker.sweep()

    assert (await _row(session_factory, alert_id)).delivery == Delivery.POSTED


async def test_a_report_sent_but_not_recorded_is_no_failed_attempt(session_factory, monkeypatch, notices):
    async def broken(*args, **kwargs):
        raise RuntimeError("database gone")

    alert_id = await _posted_alert(session_factory)
    fake = FakeDiscord()
    worker = _worker(session_factory, fake, max_attempts=1)
    with monkeypatch.context() as patched:
        patched.setattr(ReportDeliveryRepository, "mark_posted", broken)
        await worker.sweep()

    await worker.sweep()

    row = await _row(session_factory, alert_id)
    assert (row.delivery, row.post_attempts, len(fake.reports)) == (Delivery.POSTED, 0, 1)
    assert notices == []


async def test_a_refused_thread_post_is_not_discord_failing(session_factory, notices):
    alert_id = await _posted_alert(session_factory)
    fake = FakeDiscord()
    fake.send_failures = [refusal(discord.Forbidden, 403)] * 2  # with the chart, then without
    health = HealthTracker("bot")

    await _worker(session_factory, fake, health=health, max_attempts=1).sweep()

    assert not health.is_failing(Source.DISCORD)
    (ping,) = notices
    assert f"#{alert_id}" in ping


async def test_a_failing_report_never_stops_or_delays_an_alert(session_factory, notices):
    fake = FakeDiscord()
    fake.fail_when = lambda post: post.layout is not None and post.layout.header.endswith(" Report")
    worker = _worker(session_factory, fake)
    (first,) = await _insert(session_factory, _alert("AAA"))
    await worker.sweep()
    (second,) = await _insert(session_factory, _alert("BBB"))

    await worker.sweep()

    assert [m.nonce for m in fake.messages] == [first, second]
    assert (await _row(session_factory, first)).post_attempts == 2


async def test_a_hung_report_send_is_abandoned_as_a_failure(session_factory, monkeypatch, notices):
    monkeypatch.setattr("rs_bot.report_delivery.DISCORD_TIMEOUT_SECONDS", 0.05)
    alert_id = await _posted_alert(session_factory)
    fake = FakeDiscord()
    fake.before_send = lambda: asyncio.sleep(30)

    await _worker(session_factory, fake).sweep()

    row = await _row(session_factory, alert_id)
    assert (row.delivery, row.post_attempts) == (Delivery.SENDING, 1)


# -- what it shows --------------------------------------------------------------------------


def _bar(day: date, close: float, fetched_at: datetime, symbol: str = "GME") -> StoredDailyBar:
    return StoredDailyBar(
        symbol=symbol, session_date=day, open=close, high=close, low=close, close=close,
        volume=1_000_000, fetched_at=fetched_at, adjusted=True,
    )


def _snapshot(polled_at: datetime, rank: int, mentions: int) -> PopularitySnapshot:
    return PopularitySnapshot(
        polled_at=polled_at, source="apewisdom", ticker="GME", rank=rank, mentions=mentions,
        upvotes=None, fetched_at=polled_at, origin=PopularityOrigin.LIVE,
    )


async def test_a_report_sent_late_reads_nothing_newer_than_its_alerts_poll(session_factory, monkeypatch):
    drawn = []
    draw = rs_bot.graphs.draw_candle_graph

    def keep(symbol, graph):
        drawn.append(graph)
        return draw(symbol, graph)

    monkeypatch.setattr(rs_bot.graphs, "draw_candle_graph", keep)
    before, later = datetime(2026, 7, 2, 23, 0, tzinfo=UTC), HIT + timedelta(minutes=10)
    async with session_factory() as s:
        await DailyBarRepository(s).insert_many(
            [
                _bar(date(2026, 7, 2), 20.0, before),
                _bar(HIT.date(), 99.0, later),
                _bar(date(2026, 7, 2), 500.0, before, "SPY"),
                _bar(HIT.date(), 501.0, later, "SPY"),
            ]
        )
        await PopularityRepository(s).insert_many(
            [_snapshot(HIT, 12, 340), _snapshot(HIT + timedelta(minutes=30), 1, 9999)]
        )
        await s.commit()
    await _insert(session_factory, _surge_alert())
    fake = FakeDiscord()

    await _worker(session_factory, fake, clock=FixedClock(HIT + timedelta(minutes=55))).sweep()

    (report,) = fake.reports
    fields = sections(report.post.layout)
    assert "Price (closed Thu Jul 2 at $20.00)" in fields
    assert fields["Popularity"].split("\n") == [
        f"As of <t:{int(HIT.timestamp())}:f> (<t:{int(HIT.timestamp())}:R>)",
        "#12 with 340 mentions; too little history to say what's normal",
    ]
    (graph,) = drawn
    assert graph.days[-1] == MentionDay(HIT.date(), 340)
    assert [(day, candle.close) for day, candle in graph.candles if candle] == [(date(2026, 7, 2), 20.0)]


async def test_the_price_saved_with_the_alert_is_shown_with_its_quote_time(session_factory):
    facts = SurgeFacts(
        price_move=PriceMoveFact(last_price=12.5, previous_close=10.0, change_pct=25.0, quote_time=HIT),
        next_earnings=FactUnavailable(reason="test"),
    )
    await _insert(session_factory, _surge_alert(facts).model_copy(update={"alert_price": 12.5, "quote_time": HIT}))
    fake = FakeDiscord()

    await _worker(session_factory, fake).sweep()

    (report,) = fake.reports
    stamp = f"<t:{int(HIT.timestamp())}:f> (<t:{int(HIT.timestamp())}:R>)"
    assert _panel(report) == [
        "**GME**",
        f"$12.50 at the Alert, +25.00% from the previous close, as of {stamp}",
        "Next earnings unavailable: test",
    ]


async def test_a_missing_saved_price_is_named_with_its_reason(session_factory):
    facts = SurgeFacts(
        price_move=FactUnavailable(reason="Schwab did not answer"), next_earnings=FactUnavailable(reason="test")
    )
    await _insert(session_factory, _surge_alert(facts))
    fake = FakeDiscord()

    await _worker(session_factory, fake).sweep()

    assert _panel(fake.reports[0])[1] == "Price at the Alert unavailable: Schwab did not answer"


async def test_a_staged_test_alert_outside_the_universe_still_gets_a_report(session_factory):
    await stage(session_factory)
    fake = FakeDiscord()

    # The staged Alert is hit at the real time, so the clock is the real one's near past. No day
    # is a session, or whether the run is in market hours would change the Report.
    closed = SimpleNamespace(is_session=lambda day: False)
    await _worker(session_factory, fake, clock=FixedClock(datetime.now(UTC)), calendar=closed).sweep()

    (report,) = fake.reports
    assert _panel(report)[0].startswith("**TEST-")
    assert _panel(report)[1] == "Price at the Alert unavailable: no price was saved with the Alert"
    assert sections(report.post.layout) == {
        "Popularity": "No Popularity is stored for this stock.",
        "Price": "No daily bars are stored for this stock.",
        "Volume": "No daily bars are stored for this stock.",
        "Options": "No options chain is stored for this stock.",
        "Past hits": "P Popularity surge: none stored\nV Volume surge: none stored",
    }


async def test_a_thread_report_leaves_out_its_own_alert_and_the_track_record(session_factory):
    earlier = HIT - timedelta(days=4)
    (old,) = await _insert(session_factory, _surge_alert().model_copy(update={"triggered_at": earlier}))
    async with session_factory() as s:
        await AlertRepository(s).mark_posted(old, 9, earlier)
        await s.execute(text("DELETE FROM report_delivery"))
        await s.commit()
    await _insert(session_factory, _surge_alert())
    fake = FakeDiscord()

    await _worker(session_factory, fake).sweep()

    (report,) = fake.reports
    fields = sections(report.post.layout)
    assert [name for name in fields if name.startswith("Track record")] == []
    name = "Past hits (moves vs SPY after each)"
    rows = fields[name].split("\n")[4:-2]
    assert [row.split()[:3] for row in rows] == [["P", f"{earlier:%b}", f"{earlier.day}*"]]


async def test_a_thread_report_shows_another_triggers_hit_from_an_earlier_day(session_factory):
    earlier = HIT - timedelta(days=4)
    (old,) = await _insert(session_factory, _surge_alert().model_copy(update={"symbol": "ABCD", "triggered_at": earlier}))
    async with session_factory() as s:
        await AlertRepository(s).mark_posted(old, 9, earlier)
        await s.execute(text("DELETE FROM report_delivery"))
        await s.commit()
    await _insert(session_factory, volume_alert())
    fake = FakeDiscord()

    await _worker(session_factory, fake, clock=FixedClock(HIT + timedelta(minutes=5))).sweep()

    (report,) = fake.reports
    fields = sections(report.post.layout)
    assert [name for name in fields if name.startswith("Track record")] == []
    lines = fields["Past hits (moves vs SPY after each)"].split("\n")
    # Its own Alert's case is left out, so Volume surge has none.
    assert lines[0].startswith("P Popularity surge: 1")
    assert lines[1].startswith("V Volume surge: none")
    assert [line.split()[:3] for line in lines[4:-2]] == [["P", f"{earlier:%b}", f"{earlier.day}*"]]


@pytest.mark.parametrize(("price_move", "label"), [(False, "volume only"), (True, "volume with a price move")])
async def test_a_volume_surge_alert_posts_with_the_track_record_of_its_kind(session_factory, price_move, label):
    async with session_factory() as s:
        await TrackRecordRepository(s).upsert(
            [
                TrackRecord(
                    trigger=trigger, rule_version="1", kind=kind, horizon=horizon, computed_at=HIT - timedelta(days=1),
                    cases=cases, live_cases=3, outcomes=cases, median_excess=0.01, rest_of_day_cases=cases,
                    rest_of_day_median_excess=0.002, rest_of_day_share_beating=0.6,
                )
                for trigger, kind, cases in (
                    ("volume_surge", "volume_only", 41), ("volume_surge", "price_move", 57),
                    ("popularity_surge", "", 99),
                )
                for horizon in (1, 5, 20)
            ]
        )
        await s.commit()
    await _insert(session_factory, volume_alert(volume_figures(price_move=price_move)))
    fake = FakeDiscord()

    await _worker(session_factory, fake, clock=FixedClock(HIT + timedelta(minutes=5))).sweep()

    (message,) = [m for m in fake.history if m.where == 0]
    (shown,) = [row.text.split("\n") for row in message.post.layout.rows if row.label == f"Track record: {label}"]
    count = 57 if price_move else 41
    assert shown[:3] == [
        f"{label.capitalize()} cases",
        f"{count} cases, 3 live (the rest replayed from history)",
        f"Rest of that day: median +0.2% vs SPY, 60% beat it ({count} cases)",
    ]


# -- threads and crashes --------------------------------------------------------------------


async def test_a_report_waits_for_the_thread(session_factory, notices):
    fake = FakeDiscord()
    fake.open_thread_failures = [RuntimeError("no permission")]
    clock = FixedClock(SOON)
    worker = _worker(session_factory, fake, clock=clock, retry_gap_seconds=60)
    (alert_id,) = await _insert(session_factory, _alert("AAA"))

    await worker.sweep()
    assert fake.reports == []
    assert (await _row(session_factory, alert_id)).post_attempts == 0

    clock.advance(timedelta(minutes=2))
    await worker.sweep()
    assert len(fake.reports) == 1
    assert notices == []


async def test_a_report_found_in_the_thread_is_recorded_not_sent_again(session_factory):
    alert_id = await _posted_alert(session_factory)
    await _mark_sending(session_factory, alert_id)
    fake = FakeDiscord()
    posted = _planted(fake, alert_id)

    await _worker(session_factory, fake, clock=FixedClock(HIT + timedelta(days=1))).sweep()

    assert fake.history == [posted]
    row = await _row(session_factory, alert_id)
    assert (row.delivery, row.message_id) == (Delivery.POSTED, posted.id)


async def test_a_report_in_the_new_layout_is_found_by_its_marker(session_factory):
    alert_id = await _posted_alert(session_factory)
    await _mark_sending(session_factory, alert_id)
    fake = FakeDiscord()
    planted = fake.plant(_layout_report(alert_id), report_nonce(alert_id), where=500 + alert_id)

    await _worker(session_factory, fake).sweep()

    assert fake.history == [planted]
    row = await _row(session_factory, alert_id)
    assert (row.delivery, row.message_id) == (Delivery.POSTED, planted.id)


async def test_a_crash_before_the_send_sends_it(session_factory):
    alert_id = await _posted_alert(session_factory)
    await _mark_sending(session_factory, alert_id)
    fake = FakeDiscord()

    await _worker(session_factory, fake).sweep()

    assert len(fake.reports) == 1
    assert (await _row(session_factory, alert_id)).delivery == Delivery.POSTED


async def test_an_unreadable_history_posts_nothing_until_it_can_be_read(session_factory, notices):
    alert_id = await _posted_alert(session_factory)
    await _mark_sending(session_factory, alert_id)
    fake = FakeDiscord()
    posted = _planted(fake, alert_id)
    fake.history_failure = RuntimeError("a bug in reading")
    worker = _worker(session_factory, fake)

    await worker.sweep()
    await worker.sweep()
    assert fake.history == [posted]
    assert (await _row(session_factory, alert_id)).delivery == Delivery.SENDING

    fake.history_failure = None
    await worker.sweep()
    assert fake.history == [posted]
    assert (await _row(session_factory, alert_id)).message_id == posted.id
    assert notices == []


async def test_an_unreadable_history_past_the_hour_gives_the_report_up(session_factory, notices):
    alert_id = await _posted_alert(session_factory)
    await _mark_sending(session_factory, alert_id)
    fake = FakeDiscord()
    fake.history_failure = RuntimeError("a bug in reading")

    await _worker(session_factory, fake, clock=FixedClock(HIT + timedelta(hours=2))).sweep()

    assert fake.history == []
    assert (await _row(session_factory, alert_id)).delivery == Delivery.STALE
    assert len(notices) == 1


# -- giving up ------------------------------------------------------------------------------


@pytest.mark.parametrize("threaded", [True, False])
async def test_a_report_still_unposted_after_an_hour_is_given_up_with_one_ping(session_factory, notices, threaded):
    alert_id = await _posted_alert(session_factory, threaded=threaded)
    fake = FakeDiscord()
    worker = _worker(session_factory, fake, clock=FixedClock(HIT + timedelta(hours=1, seconds=1)))

    await worker.sweep()
    await worker.sweep()

    assert fake.reports == []
    assert (await _row(session_factory, alert_id)).delivery == Delivery.STALE
    (ping,) = notices
    assert f"#{alert_id}" in ping and "AAA" in ping and "an hour" in ping
    assert worker.counters["reports_abandoned_total"] == 1


async def test_a_report_out_of_attempts_is_given_up_with_one_ping(session_factory, notices):
    alert_id = await _posted_alert(session_factory)
    fake = FakeDiscord()
    fake.fail_when = lambda post: True
    worker = _worker(session_factory, fake, max_attempts=2)

    for _ in range(3):
        await worker.sweep()

    assert (await _row(session_factory, alert_id)).post_attempts == 2
    (ping,) = notices
    assert f"#{alert_id}" in ping and "failed 2 times" in ping


async def test_no_report_ping_while_discord_is_reported_failing(session_factory, notices):
    await _posted_alert(session_factory)
    fake = FakeDiscord()
    fake.send_failures = [ConnectionError("down")]
    health = HealthTracker("bot")
    worker = _worker(session_factory, fake, health=health, max_attempts=1)

    await worker.sweep()

    assert health.is_failing(Source.DISCORD)
    assert [n.startswith("Discord is failing") for n in notices] == [True]


async def test_a_deleted_thread_is_not_discord_failing_and_still_pings(session_factory, notices):
    alert_id = await _posted_alert(session_factory)
    fake = FakeDiscord()
    fake.send_failures = [refusal(discord.NotFound, 404)] * 2  # with the chart, then without
    health = HealthTracker("bot")

    await _worker(session_factory, fake, health=health, max_attempts=1).sweep()

    assert not health.is_failing(Source.DISCORD)
    (ping,) = notices
    assert f"#{alert_id}" in ping


async def test_a_report_that_cannot_be_built_counts_an_attempt(session_factory, monkeypatch, notices):
    async def broken(*args, **kwargs):
        raise RuntimeError("planted")

    monkeypatch.setattr("rs_bot.report_delivery.build_report", broken)
    alert_id = await _posted_alert(session_factory)

    await _worker(session_factory, FakeDiscord()).sweep()

    assert (await _row(session_factory, alert_id)).post_attempts == 1


# -- the graph ------------------------------------------------------------------------------


def _is_png(image: bytes | None) -> bool:
    return image is not None and image.startswith(b"\x89PNG")


async def test_a_thread_report_has_every_section_its_marker_and_the_graph(session_factory):
    await _insert(session_factory, _surge_alert())
    fake = FakeDiscord()

    await _worker(session_factory, fake).sweep()

    (report,) = fake.reports
    assert [row.label for row in report.post.layout.rows] == ["Popularity", "Price and volume", "Options", "Past hits"]
    assert report.post.layout.header == "**GME** Report"
    assert report.post.layout.paper_trade == "GME"
    assert _is_png(report.post.images[0].data)


async def test_a_graph_that_cannot_be_drawn_leaves_the_post_and_its_marker(session_factory, monkeypatch, notices):
    def broken(*args):
        raise RuntimeError("planted")

    monkeypatch.setattr(rs_bot.graphs, "draw_candle_graph", broken)
    alert_id = await _posted_alert(session_factory)
    fake = FakeDiscord()
    worker = _worker(session_factory, fake)

    await worker.sweep()

    assert worker.counters["report_part_failures_total"] == 1
    (report,) = fake.reports
    assert [image.filename for image in report.post.images] == ["recent.png", "change.png"]
    assert report.post.layout.graph == GRAPH_FAILED
    assert _marker(report) == report_marker(alert_id)
    assert (await _row(session_factory, alert_id)).delivery == Delivery.POSTED
    assert notices == []


async def test_without_attach_files_the_post_goes_and_the_operator_is_pinged_once(session_factory, notices):
    first = await _posted_alert(session_factory, "AAA")
    second = await _posted_alert(session_factory, "BBB")
    fake = FakeDiscord()
    fake.attach_failure = refusal(discord.Forbidden, 403)

    await _worker(session_factory, fake).sweep()

    assert [(m.post.images, m.post.layout.graph) for m in fake.reports] == [((), GRAPH_REFUSED)] * 2
    assert [_marker(m) for m in fake.reports] == [report_marker(first), report_marker(second)]
    for alert_id in (first, second):
        assert (await _row(session_factory, alert_id)).delivery == Delivery.POSTED
    (ping,) = notices
    assert "Attach Files" in ping


async def test_a_text_only_report_left_unrecorded_is_found_not_sent_again(session_factory, monkeypatch):
    async def broken(*args, **kwargs):
        raise RuntimeError("database gone")

    alert_id = await _posted_alert(session_factory)
    fake = FakeDiscord()
    fake.attach_failure = refusal(discord.HTTPException, 413)
    worker = _worker(session_factory, fake)
    with monkeypatch.context() as patched:
        patched.setattr(ReportDeliveryRepository, "mark_posted", broken)
        await worker.sweep()

    await worker.sweep()

    (report,) = fake.reports
    assert (await _row(session_factory, alert_id)).message_id == report.id


async def test_any_other_refused_graph_posts_without_a_ping(session_factory, notices):
    await _posted_alert(session_factory)
    fake = FakeDiscord()
    fake.attach_failure = refusal(discord.HTTPException, 413)

    await _worker(session_factory, fake).sweep()

    assert fake.reports[0].post.layout.graph == GRAPH_REFUSED
    assert notices == []


async def test_a_slow_refusal_leaves_the_text_its_own_time_to_send(session_factory, monkeypatch, notices):
    monkeypatch.setattr("rs_bot.report_delivery.DISCORD_TIMEOUT_SECONDS", 1.0)
    alert_id = await _posted_alert(session_factory)
    fake = FakeDiscord()
    send = fake.send_report

    async def slow(thread_id, report, *, alert_id):
        await asyncio.sleep(0.6)  # each send is within the limit, the two together are not
        if report.images:
            raise refusal(discord.HTTPException, 413)
        return await send(thread_id, report, alert_id=alert_id)

    fake.send_report = slow

    await _worker(session_factory, fake).sweep()

    row = await _row(session_factory, alert_id)
    assert (row.delivery, row.post_attempts) == (Delivery.POSTED, 0)
    assert notices == []


async def test_a_server_error_on_the_graph_is_retried_with_it(session_factory, notices):
    alert_id = await _posted_alert(session_factory)
    fake = FakeDiscord()
    fake.attach_failure = refusal(discord.DiscordServerError, 503)
    worker = _worker(session_factory, fake)

    await worker.sweep()
    assert fake.reports == []

    fake.attach_failure = None
    await worker.sweep()
    assert _is_png(fake.reports[0].post.images[0].data)
    assert (await _row(session_factory, alert_id)).post_attempts == 1


async def test_a_new_alert_does_not_wait_for_a_graph_being_drawn(session_factory, monkeypatch, notices):
    drawing, finish = threading.Event(), threading.Event()
    figure = rs_bot.chart.candle_figure

    def slow(symbol, data):
        drawing.set()
        assert finish.wait(30)
        return figure(symbol, data)

    monkeypatch.setattr(rs_bot.chart, "candle_figure", slow)
    first = await _posted_alert(session_factory, "AAA")
    fake = FakeDiscord()
    worker = _worker(session_factory, fake)
    try:
        async with asyncio.timeout(20):
            sweeping = asyncio.create_task(worker.sweep())
            assert await asyncio.to_thread(drawing.wait, 10)
            (second,) = await _insert(session_factory, _alert("BBB"))
            worker.wake.set()
            await sweeping  # returns while the thread is still drawing
            assert not finish.is_set() and fake.reports == []

            # The next sweep posts the Alert while the abandoned drawing still holds the lock.
            worker.wake.clear()
            sweeping = asyncio.create_task(worker.sweep())
            while second not in [m.nonce for m in fake.messages]:
                await asyncio.sleep(0.01)
            assert fake.reports == []
            finish.set()
            await sweeping
    finally:
        finish.set()

    assert [m.nonce for m in fake.reports] == [f"report-{first}", f"report-{second}"]
    assert all(_is_png(m.post.images[0].data) for m in fake.reports)
    for alert_id in (first, second):
        row = await _row(session_factory, alert_id)
        assert (row.delivery, row.post_attempts) == (Delivery.POSTED, 0)
    assert notices == []


@pytest.mark.parametrize(
    ("hit", "mark", "shown"),
    [
        # HIT's own session, Mon Jul 6: before the open, mid-session and after the close.
        (datetime(2026, 7, 6, 12, 0, tzinfo=UTC), None, None),
        (datetime(2026, 7, 6, 15, 0, tzinfo=UTC), datetime(2026, 7, 6, 15, 0, tzinfo=UTC), "Mon Jul 6"),
        (datetime(2026, 7, 6, 20, 30, tzinfo=UTC), datetime(2026, 7, 6, 20, 0, tzinfo=UTC), "Mon Jul 6"),
        # A half day, closed at 13:00 Eastern.
        (datetime(2026, 11, 27, 16, 0, tzinfo=UTC), datetime(2026, 11, 27, 16, 0, tzinfo=UTC), "Fri Nov 27"),
    ],
)
async def test_a_thread_report_shows_the_reading_at_its_alerts_time(session_factory, hit, mark, shown):
    later = hit + timedelta(minutes=15)
    async with session_factory() as s:
        repository = IntradayRepository(s)
        for at, volume in ((mark, 1_000_000), (later, 9_000_000)):
            if at is None:
                continue
            await repository.insert_readings(
                [
                    IntradayReading(
                        polled_at=at, symbol="GME", price=12.0, previous_close=10.0, volume=volume,
                        quote_time=at, origin=ReadingOrigin.LIVE,
                    )
                ]
            )
            await repository.record_poll(IntradayPoll(polled_at=at, asked=1, read=1, failed=0, completed_at=at))
        await s.commit()
    await _insert(session_factory, _surge_alert().model_copy(update={"triggered_at": hit}))
    fake = FakeDiscord()

    worker = _worker(session_factory, fake, clock=FixedClock(later + timedelta(minutes=5)))
    await worker.sweep()

    (report,) = fake.reports
    lines = [
        line for text in sections(report.post.layout).values() for line in text.split("\n") if line.startswith("Today")
    ]
    if shown is None:
        assert lines == []
    else:
        assert lines[0].startswith(f"Today ({shown}): $12.00, +20.0%")
        assert lines[1].startswith(f"Today ({shown}): 1.0M shares by <t:{int(mark.timestamp())}:t>")


async def test_a_volume_surge_alert_posts_with_its_report_as_of_the_reading_that_fired(session_factory):
    later = HIT + timedelta(minutes=15)
    async with session_factory() as s:
        repository = IntradayRepository(s)
        for at, volume in ((HIT, 2_100_000), (later, 9_000_000)):
            await repository.insert_readings(
                [
                    IntradayReading(
                        polled_at=at, symbol="ABCD", price=20.14, previous_close=20.06, volume=volume,
                        quote_time=at, origin=ReadingOrigin.LIVE,
                    )
                ]
            )
            await repository.record_poll(IntradayPoll(polled_at=at, asked=1, read=1, failed=0, completed_at=at))
        await s.commit()
    await _insert(session_factory, volume_alert())
    fake = FakeDiscord()

    await _worker(session_factory, fake, clock=FixedClock(later + timedelta(minutes=5))).sweep()

    (message,) = [m for m in fake.history if m.where == 0]
    assert message.post.layout.header.startswith("**ABCD** volume at")
    (report,) = fake.reports
    assert _panel(report)[1].startswith(f"$20.14 at the Alert, +0.40% from the previous close, as of <t:{int(HIT.timestamp())}:f>")
    assert _panel(report)[2] == "Next earnings: Feb 4, 2027, estimated"
    values = sections(report.post.layout).values()
    today = [line for value in values for line in value.split("\n") if line.startswith("Today")]
    assert today[1].startswith(f"Today (Mon Jul 6): 2.1M shares by <t:{int(HIT.timestamp())}:t>")


async def test_a_volume_surge_alert_older_than_an_hour_is_not_posted(session_factory):
    await _insert(session_factory, volume_alert())
    fake = FakeDiscord()

    await _worker(session_factory, fake, clock=FixedClock(HIT + timedelta(minutes=61))).sweep()

    assert fake.sent == [] and fake.reports == []
