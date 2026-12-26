"""A reply from its stored row to the post in the Alert's thread: its figures and graph read
as of its own poll, over a real database, and delivery's recovery by the marker."""

from datetime import date, timedelta
from types import SimpleNamespace

import discord
import pytest

import rs_bot.chart
import rs_bot.graphs
import rs_bot.report
from rs_bot.counters import new_counters
from rs_bot.graphs import NO_READINGS
from rs_bot.layout import ROW_GRAPH_FAILED, ROW_GRAPH_REFUSED
from rs_bot.render import Post
from rs_bot.sweep import SweepWorker
from rs_bot.testing import (
    HIT,
    FakeDiscord,
    FixedClock,
    choose_alert_channel,
    surge_alert,
    volume_figures,
)
from rs_domain import (
    POPULARITY_SURGE,
    VOLUME_SURGE,
    Alert,
    EarningsOrigin,
    EscalationPayload,
    IntradayReading,
    PopularityFigures,
    PopularityOrigin,
    PopularitySnapshot,
    ReadingOrigin,
    StoredEarnings,
    previous_session,
    session_marks,
)
from rs_observability import HealthTracker
from rs_persistence import (
    AlertRepository,
    AlertRow,
    EarningsSnapshotRepository,
    IntradayRepository,
    PopularityRepository,
)
from rs_sources.calendar import ExchangeCalendar

CALENDAR = ExchangeCalendar()
DAY = HIT.date()
# The reply's poll, half an hour after the Alert's.
POLLED = HIT + timedelta(minutes=30)
NOW = POLLED + timedelta(minutes=5)
FIGURES = {
    POPULARITY_SURGE: PopularityFigures(rank=3, mentions=240, rank_24h_ago=80, mentions_24h_ago=40),
    VOLUME_SURGE: volume_figures(polled_at=POLLED),
}


def _reply(trigger: str, alert_id: int, **payload) -> Alert:
    payload = {"figures": FIGURES[trigger], "first_of_trigger": True} | payload
    return Alert(
        symbol="GME",
        trigger=trigger,
        triggered_at=POLLED,
        payload=EscalationPayload(polled_at=POLLED, **payload).model_dump(mode="json"),
        rule_version="1",
        reply_to=alert_id,
    )


@pytest.fixture(autouse=True)
async def _alert_channel(session_factory):
    await choose_alert_channel(session_factory)


def _worker(session_factory, fake: FakeDiscord, counters: dict[str, int] | None = None) -> SweepWorker:
    return SweepWorker(
        session_factory,
        fake,
        clock=FixedClock(NOW),
        sweep_seconds=60,
        health=HealthTracker("bot"),
        counters=counters or new_counters(),
        retry_gap_seconds=0,
        calendar=CALENDAR,
    )


async def _insert(session_factory, alert: Alert) -> int:
    async with session_factory() as session:
        row_id = await AlertRepository(session).insert(alert)
        await session.commit()
    return row_id


async def _alerted(session_factory, fake: FakeDiscord) -> int:
    """A posted Alert with its thread."""
    alert_id = await _insert(session_factory, surge_alert())
    await _worker(session_factory, fake).sweep()
    return alert_id


def _reading(mark, price: float, symbol: str) -> IntradayReading:
    return IntradayReading(
        polled_at=mark, symbol=symbol, price=price, previous_close=20.0, volume=500_000, quote_time=mark,
        origin=ReadingOrigin.LIVE,
    )


def _snapshot(at, mentions: int) -> PopularitySnapshot:
    return PopularitySnapshot(
        polled_at=at, ticker="GME", rank=3, mentions=mentions, upvotes=1, rank_24h_ago=None,
        mentions_24h_ago=None, fetched_at=at, origin=PopularityOrigin.LIVE,
    )


async def _history(session_factory) -> None:
    """Polls and readings up to and after the reply's poll, and an earnings date."""
    before = previous_session(CALENDAR, DAY)
    later = [mark for mark in session_marks(CALENDAR, DAY) if mark > POLLED]
    readings = [_reading(mark, 20.0, symbol) for mark in session_marks(CALENDAR, before) for symbol in ("GME", "SPY")]
    for mark in session_marks(CALENDAR, DAY):
        if mark <= POLLED:
            readings += [_reading(mark, 22.0, "GME"), _reading(mark, 20.0, "SPY")]
    readings.append(_reading(later[0], 99.0, "GME"))
    listed = StoredEarnings(
        snapshot_date=DAY, origin=EarningsOrigin.NIGHTLY, ticker="GME", report_date=date(2026, 8, 4),
        time_of_day=None, fiscal_quarter=None, eps_forecast=None, estimate_count=None,
        eps_actual=None, surprise_pct=None, fetched_at=HIT - timedelta(hours=12),
    )
    polls = [_snapshot(HIT, 100), _snapshot(POLLED, 240), _snapshot(POLLED + timedelta(minutes=30), 9_999)]
    async with session_factory() as session:
        await IntradayRepository(session).insert_readings(readings)
        await PopularityRepository(session).insert_many(polls)
        await EarningsSnapshotRepository(session).insert_many([listed])
        await session.commit()


@pytest.fixture
def figures(monkeypatch) -> dict:
    """The data each graph drew and the figure it made, by the function that drew it."""
    drawn = {}
    for name in ("recent_figure", "sessions_figure"):
        original = getattr(rs_bot.chart, name)

        def keep(symbol, graph, name=name, original=original):
            drawn[name] = (graph, original(symbol, graph))
            return drawn[name][1]

        monkeypatch.setattr(rs_bot.chart, name, keep)
    return drawn


def _replies(fake: FakeDiscord) -> list:
    return [message for message in fake.messages if message.where != 0]


async def _replied(session_factory, trigger: str, fake: FakeDiscord | None = None, **payload):
    fake = fake or FakeDiscord()
    alert_id = await _alerted(session_factory, fake)
    reply_id = await _insert(session_factory, _reply(trigger, alert_id, **payload))
    await _worker(session_factory, fake).sweep()
    (message,) = _replies(fake)
    assert message.nonce == reply_id and message.post.layout is not None
    return message


def _row(message):
    (row,) = message.post.layout.rows
    assert row.label == "Activity since the Alert"
    return row


async def test_a_popularity_reply_shows_mentions_over_five_days_as_of_its_poll(session_factory, figures):
    await _history(session_factory)

    message = await _replied(session_factory, POPULARITY_SURGE)

    row = _row(message)
    assert [image.filename for image in message.post.images] == ["recent.png"] == [row.graph.filename]
    # The panel's price and earnings, and the graph, stop at the reply's own poll.
    assert "$22.00, +10.00% from the previous close" in message.text
    assert "Next earnings: Aug 4, 2026" in message.text
    assert f"price as of <t:{int(POLLED.timestamp())}:f>" in message.text
    _, drawn = figures["recent_figure"]
    mentions, price = drawn.axes
    assert 9_999 not in mentions.lines[0].get_ydata() and 240 in mentions.lines[0].get_ydata()
    assert all(99.0 not in line.get_ydata() for line in price.lines)
    assert "latest $22.00" in row.graph.description and "9,999" not in row.graph.description
    assert message.role_ids == () and message.mentions_allowed is False


async def test_a_volume_reply_shows_five_sessions_of_volume_as_of_its_poll(session_factory, figures):
    await _history(session_factory)

    message = await _replied(session_factory, VOLUME_SURGE)

    row = _row(message)
    assert [image.filename for image in message.post.images] == ["sessions.png"] == [row.graph.filename]
    graph, _ = figures["sessions_figure"]
    prices = [step.price for session in graph.sessions for step in session.steps if step.price is not None]
    assert max(prices) == 22.0
    assert "**GME** Volume surge also fired" in message.text
    assert message.post.layout.graph is None and message.post.layout.note is None


@pytest.mark.parametrize("trigger", [POPULARITY_SURGE, VOLUME_SURGE])
async def test_a_reply_with_nothing_stored_still_posts_and_says_what_is_missing(session_factory, trigger):
    message = await _replied(session_factory, trigger)

    assert "Next earnings unavailable: no earnings calendar is stored" in message.text
    graph = _row(message).graph
    if trigger == VOLUME_SURGE:
        assert graph == NO_READINGS
    else:
        assert "no 15-minute readings are stored" in graph.description


async def test_a_reply_without_stored_details_says_so(session_factory):
    message = await _replied(session_factory, VOLUME_SURGE, first_of_trigger=False, figures=None)

    assert "It escalated; the details were not stored." in message.text
    assert "Price unavailable: no daily bars are stored" in message.text


@pytest.mark.parametrize(
    ("trigger", "draw"), [(POPULARITY_SURGE, "draw_recent_graph"), (VOLUME_SURGE, "draw_sessions_graph")]
)
async def test_a_reply_whose_graph_cannot_be_drawn_goes_without_it(session_factory, monkeypatch, trigger, draw):
    def fail(*args):
        raise RuntimeError("planted graph fault")

    await _history(session_factory)
    fake = FakeDiscord()
    alert_id = await _alerted(session_factory, fake)
    monkeypatch.setattr(rs_bot.graphs, draw, fail)
    await _insert(session_factory, _reply(trigger, alert_id))
    counters = new_counters()

    await _worker(session_factory, fake, counters).sweep()

    (message,) = _replies(fake)
    assert message.post.images == () and _row(message).graph == ROW_GRAPH_FAILED
    assert counters["graph_failures_total"] == 1


@pytest.mark.parametrize("trigger", [POPULARITY_SURGE, VOLUME_SURGE])
async def test_a_reply_fact_that_cannot_be_read_is_counted_and_the_reply_still_posts(
    session_factory, monkeypatch, trigger
):
    def fail(*args, **kwargs):
        raise RuntimeError("planted")

    await _history(session_factory)
    fake = FakeDiscord()
    alert_id = await _alerted(session_factory, fake)
    monkeypatch.setattr(rs_bot.report, "security_name", fail)
    await _insert(session_factory, _reply(trigger, alert_id))
    counters = new_counters()

    await _worker(session_factory, fake, counters).sweep()

    assert len(_replies(fake)) == 1
    assert counters["fact_read_failures_total"] == 1


async def test_a_reply_discord_refuses_with_its_graph_goes_once_without_it(session_factory, notices):
    await _history(session_factory)
    fake = FakeDiscord()
    alert_id = await _alerted(session_factory, fake)
    fake.attach_failure = discord.HTTPException(SimpleNamespace(status=413, reason="planted"), "planted")
    await _insert(session_factory, _reply(POPULARITY_SURGE, alert_id))

    await _worker(session_factory, fake).sweep()

    (message,) = _replies(fake)
    assert message.post.images == () and _row(message).graph == ROW_GRAPH_REFUSED
    assert notices == []


async def test_a_reply_posts_once_and_brings_no_second_report(session_factory):
    fake = FakeDiscord()
    await _replied(session_factory, VOLUME_SURGE, fake)

    await _worker(session_factory, fake).sweep()

    assert len(fake.messages) == 2 and len(fake.reports) == 1


async def test_a_reply_sent_but_not_recorded_is_found_by_its_marker(session_factory):
    fake = FakeDiscord()
    alert_id = await _alerted(session_factory, fake)
    reply_id = await _insert(session_factory, _reply(VOLUME_SURGE, alert_id))
    fake.fail_after_posting = [ConnectionError("lost")]
    counters = new_counters()
    worker = _worker(session_factory, fake, counters)

    await worker.sweep()
    await worker.sweep()

    (message,) = _replies(fake)
    assert message.post.layout.marker == f"alert #{reply_id}"
    assert counters["posts_reconciled_total"] == 1


async def test_a_reply_posted_as_an_embed_before_the_layout_is_still_found(session_factory):
    fake = FakeDiscord()
    alert_id = await _alerted(session_factory, fake)
    reply_id = await _insert(session_factory, _reply(VOLUME_SURGE, alert_id))
    async with session_factory() as session:
        assert await AlertRepository(session).mark_sending(reply_id)
        await session.commit()
        thread_id = (await session.get_one(AlertRow, alert_id)).thread_id
    old = discord.Embed(title="GME").set_footer(text=f"alert #{reply_id} | reply to #{alert_id}")
    planted = fake.plant(Post(old), None, where=thread_id)

    await _worker(session_factory, fake).sweep()

    assert _replies(fake) == [planted]
    async with session_factory() as session:
        assert (await session.get_one(AlertRow, reply_id)).message_id == planted.id
