"""A Volume surge Alert from its stored row to the post: what is read as of the reading that
fired, over a real database, and its two graphs."""

from datetime import timedelta
from types import SimpleNamespace

import discord
import pytest
from sqlalchemy import update

import rs_bot.alert_facts
import rs_bot.chart
from rs_bot.counters import new_counters
from rs_bot.graphs import NO_READINGS
from rs_bot.layout import GRAPH_FAILED, GRAPH_REFUSED, ROW_GRAPH_REFUSED, PostImage
from rs_bot.sweep import SweepWorker
from rs_bot.testing import (
    HIT,
    FakeDiscord,
    FixedClock,
    choose_alert_channel,
    volume_alert,
)
from rs_domain import (
    IntradayReading,
    ReadingOrigin,
    StoredDailyBar,
    TrackRecord,
    previous_session,
    session_marks,
)
from rs_observability import HealthTracker
from rs_persistence import (
    AlertRepository,
    DailyBarRepository,
    IntradayReadingRow,
    IntradayRepository,
    TrackRecordRepository,
)
from rs_sources.calendar import ExchangeCalendar

CALENDAR = ExchangeCalendar()
DAY = HIT.date()  # Monday; the session before is Thursday, July 2
SESSIONS = CALENDAR.sessions_in_range(DAY - timedelta(days=300), DAY - timedelta(days=1))
# The marks up to the reading that fired, 10:30 in New York.
FIRED = [mark for mark in session_marks(CALENDAR, DAY) if mark <= HIT]


def _bar(symbol: str, day, volume: int = 1_000_000, *, fetched_at=None, close: float = 20.0) -> StoredDailyBar:
    return StoredDailyBar(
        symbol=symbol, session_date=day, open=close, high=close, low=close, close=close, volume=volume,
        fetched_at=fetched_at or HIT - timedelta(days=1), adjusted=True,
    )


def _reading(mark, volume: int, symbol: str = "ABCD", price: float = 20.1) -> IntradayReading:
    return IntradayReading(
        polled_at=mark, symbol=symbol, price=price, previous_close=20.0, volume=volume, quote_time=mark,
        origin=ReadingOrigin.LIVE,
    )


async def _store(session_factory, *, bars=(), readings=()) -> None:
    async with session_factory() as session:
        if bars:
            await DailyBarRepository(session).insert_many(list(bars))
        if readings:
            await IntradayRepository(session).insert_readings(readings)
        await session.commit()


async def _history(session_factory) -> None:
    """Daily bars, two sessions of readings and a quiet-then-heavy morning."""
    bars = [_bar(symbol, day) for symbol in ("ABCD", "SPY") for day in SESSIONS]
    before = previous_session(CALENDAR, DAY)
    readings = [_reading(mark, 20_000 * (n + 1)) for n, mark in enumerate(session_marks(CALENDAR, before))]
    # Every poll reads SPY, so its first reading is where the stored readings begin.
    readings += [_reading(mark, 1_000, "SPY") for mark in session_marks(CALENDAR, before)]
    for n, mark in enumerate(FIRED):
        readings += [_reading(mark, 525_000 * (n + 1)), _reading(mark, 1_000 * (n + 1), "SPY")]
    await _store(session_factory, bars=bars, readings=readings)


@pytest.fixture(autouse=True)
async def _alert_channel(session_factory):
    await choose_alert_channel(session_factory)


@pytest.fixture
def figures(monkeypatch) -> dict:
    """The graphs drawn, to read back the data they hold."""
    drawn = {}
    for name in ("sessions_figure", "today_figure"):
        original = getattr(rs_bot.chart, name)

        def keep(symbol, graph, name=name, original=original):
            drawn[name] = original(symbol, graph)
            return drawn[name]

        monkeypatch.setattr(rs_bot.chart, name, keep)
    return drawn


async def _posted(session_factory, fake: FakeDiscord | None = None):
    fake = fake or FakeDiscord()
    async with session_factory() as session:
        await AlertRepository(session).insert(volume_alert())
        await session.commit()
    worker = SweepWorker(
        session_factory, fake, clock=FixedClock(), sweep_seconds=60, health=HealthTracker("bot"),
        counters=new_counters(), calendar=CALENDAR,
    )
    await worker.sweep()
    (message,) = [m for m in fake.history if m.where == 0]
    assert message.post.layout is not None
    return message, worker


def _bars_drawn(panel) -> list[float]:
    return [bar.get_height() for container in panel.containers for bar in container if bar.get_height() > 0]


async def test_an_alert_shows_its_five_sessions_and_the_day_so_far(session_factory, figures):
    await _history(session_factory)

    message, _ = await _posted(session_factory)

    main, today, change = message.post.images
    assert all(image.data.startswith(b"\x89PNG") for image in (main, today, change))
    assert message.post.layout.rows[1].graph == change
    assert "Change from the close of" in change.description and "SPY: latest" in change.description
    top = message.post.layout.view().to_components()
    assert top[2]["items"][0]["media"]["url"] == "attachment://sessions.png"
    assert top[4]["items"][0]["components"][0]["items"][0]["description"] == today.description
    assert "ABCD, sessions from Thu Jul 2 to Mon Jul 6" in main.description
    assert "Steps with no data: 0" not in main.description
    assert "shares traded so far, 2.1M by 10:30 AM ET" in today.description
    assert "usual full day of 1.0M to 1.0M" in today.description

    price, shares = figures["sessions_figure"].axes
    assert price.lines
    thursday = [20_000.0] * len(session_marks(CALENDAR, previous_session(CALENDAR, DAY)))
    assert _bars_drawn(shares) == thursday + [525_000.0] * len(FIRED)
    assert [line for line in shares.lines if line.get_label() == "typical day"]
    so_far, change = figures["today_figure"].axes
    assert list(so_far.lines[0].get_ydata())[-1] == 525_000 * len(FIRED)
    assert "ABCD +0.5%" in [text.get_text() for text in change.texts]

    text = message.text
    assert "**Volume is at a three-month high; the price has barely moved.**" in text
    assert "The usual full day is 1.0M to 1.0M shares." in text


async def test_nothing_newer_than_the_reading_that_fired_is_shown(session_factory, figures):
    await _history(session_factory)
    later = session_marks(CALENDAR, DAY)[len(FIRED)]
    await _store(
        session_factory,
        readings=[_reading(later, 99_000_000, price=99.0)],
        bars=[_bar("ABCD", DAY, 99_000_000, fetched_at=later, close=99.0)],
    )

    message, _ = await _posted(session_factory)

    main, today, _ = message.post.images
    assert "99" not in main.description and "99.0M" not in today.description
    _, shares = figures["sessions_figure"].axes
    assert max(_bars_drawn(shares)) == 525_000


async def test_the_latest_past_surge_with_readings_is_drawn(session_factory, figures):
    await _history(session_factory)
    before = previous_session(CALENDAR, DAY)
    async with session_factory() as session:
        repo = AlertRepository(session)
        earlier = volume_alert()
        at = session_marks(CALENDAR, before)[3]
        alert_id = await repo.insert(earlier.model_copy(update={"triggered_at": at}))
        assert await repo.mark_sending(alert_id)
        await repo.mark_posted(alert_id, 5, at)
        await session.commit()

    message, _ = await _posted(session_factory)

    assert "Past surges drawn: Thu Jul 2." in message.post.images[1].description


async def test_a_past_surge_from_before_a_split_is_not_drawn(session_factory):
    await _history(session_factory)
    before = previous_session(CALENDAR, DAY)
    # Its readings were on a tenfold price, which the bars, restated since, no longer are.
    async with session_factory() as session:
        repo = AlertRepository(session)
        at = session_marks(CALENDAR, before)[3]
        alert_id = await repo.insert(volume_alert().model_copy(update={"triggered_at": at}))
        assert await repo.mark_sending(alert_id)
        await repo.mark_posted(alert_id, 5, at)
        await session.execute(
            update(IntradayReadingRow)
            .where(IntradayReadingRow.symbol == "ABCD", IntradayReadingRow.polled_at < FIRED[0])
            .values(previous_close=200.0, price=201.0)
        )
        await session.commit()

    message, _ = await _posted(session_factory)

    assert "No past surge to draw." in message.post.images[1].description


async def test_with_no_readings_the_graphs_are_left_out_with_the_reason(session_factory):
    message, worker = await _posted(session_factory)

    assert [image.filename for image in message.post.images] == ["change.png"]
    assert message.text.count(NO_READINGS) == 2
    assert "Usual full day: unavailable, too little history" in message.text
    assert worker.counters["graph_failures_total"] == 0


async def test_one_graph_failing_leaves_the_other(session_factory, monkeypatch):
    def fail(*args):
        raise RuntimeError("planted graph fault")

    await _history(session_factory)
    monkeypatch.setattr("rs_bot.graphs.draw_today_graph", fail)

    message, worker = await _posted(session_factory)

    assert [image.filename for image in message.post.images] == ["sessions.png", "change.png"]
    assert message.post.layout.rows[0].graph == GRAPH_FAILED
    assert worker.counters["graph_failures_total"] == 1


async def test_a_post_discord_refuses_with_its_images_goes_once_without_them(session_factory):
    await _history(session_factory)
    fake = FakeDiscord()
    fake.attach_failure = discord.HTTPException(SimpleNamespace(status=413, reason="planted"), "planted")

    message, _ = await _posted(session_factory, fake)

    layout = message.post.layout
    assert message.post.images == ()
    assert (layout.graph, layout.rows[0].graph) == (GRAPH_REFUSED, ROW_GRAPH_REFUSED)
    assert not isinstance(layout.graph, PostImage)



async def test_the_track_record_row_graphs_the_alerts_own_kind(session_factory):
    await _history(session_factory)
    spread = (0.5, 0.0, 0.0, 0.0, 0.5, 0.0, 0.0, 0.0, 0.0, 0.0, 0.0)
    records = [
        TrackRecord(
            trigger="volume_surge", rule_version=volume_alert().rule_version, kind=kind, horizon=5,
            computed_at=HIT - timedelta(hours=12), cases=count, live_cases=1, outcomes=count,
            share_at_2x=0.5, ordinary_share=0.5, median_multiple=1.0, median_excess=0.0,
            case_sizes=spread, ordinary_sizes=spread,
        )
        for kind, count in (("volume_only", 41), ("price_move", 57))
    ]
    async with session_factory() as session:
        await TrackRecordRepository(session).upsert(records)
        await session.commit()
    kind_count = 57 if "price_move" in volume_alert().payload["figures"]["fired"] else 41

    message, _ = await _posted(session_factory)

    (row,) = [row for row in message.post.layout.rows if row.label == "Track record: volume only"]
    assert row.graph in message.post.images
    assert f"{kind_count} past cases" in row.graph.description


async def test_a_fact_that_cannot_be_read_is_counted_and_the_alert_still_posts(session_factory, monkeypatch):
    def fail(*args, **kwargs):
        raise RuntimeError("planted")

    monkeypatch.setattr(rs_bot.alert_facts, "usual_volume", fail)
    await _history(session_factory)

    message, worker = await _posted(session_factory)

    assert "Usual full day: unavailable, it could not be read" in message.text
    assert worker.counters["fact_read_failures_total"] == 1
