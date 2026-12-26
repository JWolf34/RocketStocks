"""A Popularity Alert from its stored row to the post: the facts read as of its poll, over a
real database, and delivery's recovery by the marker."""

import asyncio
import math
import threading
from datetime import timedelta
from types import SimpleNamespace

import discord
import pytest
from matplotlib.dates import num2date

import rs_bot.alert_facts
import rs_bot.chart
import rs_bot.graphs
from rs_bot.counters import new_counters
from rs_bot.graphs import SIZES_NOT_MEASURED, TOO_FEW_SIZES
from rs_bot.layout import (
    GRAPH_FAILED,
    GRAPH_LATE,
    GRAPH_REFUSED,
    ROW_GRAPH_FAILED,
    ROW_GRAPH_LATE,
)
from rs_bot.render import Post
from rs_bot.sweep import SweepWorker
from rs_bot.testing import (
    CHANNEL,
    HIT,
    FakeDiscord,
    FixedClock,
    choose_alert_channel,
    surge_alert,
)
from rs_domain import (
    FactUnavailable,
    IntradayReading,
    PopularityOrigin,
    PopularitySnapshot,
    PriceMoveFact,
    ReadingOrigin,
    StoredDailyBar,
    SurgeFacts,
    TrackRecord,
    UniverseCounts,
    UniverseListing,
    UniverseSnapshot,
    eastern_day_start,
    previous_session,
    session_marks,
)
from rs_observability import HealthTracker
from rs_persistence import (
    AlertRepository,
    DailyBarRepository,
    IntradayRepository,
    PopularityRepository,
    TrackRecordRepository,
    UniverseRepository,
)
from rs_sources.calendar import ExchangeCalendar

DAY = HIT.date()  # Monday; the session before is Thursday, July 2
SESSIONS = ExchangeCalendar().sessions_in_range(DAY - timedelta(days=300), DAY - timedelta(days=1))


def _alert(quote_time=HIT):
    facts = SurgeFacts(
        price_move=PriceMoveFact(last_price=12.5, previous_close=10.0, change_pct=25.0, quote_time=quote_time),
        next_earnings=FactUnavailable(reason="no upcoming earnings date found"),
    )
    return surge_alert(facts)


def _snapshot(at, mentions: int, rank: int = 50) -> PopularitySnapshot:
    return PopularitySnapshot(
        polled_at=at,
        ticker="GME",
        rank=rank,
        mentions=mentions,
        upvotes=1,
        rank_24h_ago=None,
        mentions_24h_ago=None,
        fetched_at=at,
        origin=PopularityOrigin.LIVE,
    )


def _bar(symbol: str, day, close: float, fetched_at=None, *, adjusted: bool = True) -> StoredDailyBar:
    return StoredDailyBar(
        symbol=symbol,
        session_date=day,
        open=close,
        high=close,
        low=close,
        close=close,
        volume=1_000,
        fetched_at=fetched_at or HIT - timedelta(days=1),
        adjusted=adjusted,
    )


def _universe(name: str, as_of) -> UniverseSnapshot:
    return UniverseSnapshot(
        snapshot_date=as_of.date(),
        as_of=as_of,
        counts=UniverseCounts(nasdaq_listed=1, other_listed=1, options_symbols=1, cboe_symbols=1),
        optionable_carried=False,
        listings=(
            UniverseListing(
                symbol="GME",
                security_name=name,
                exchange="Q",
                etf=False,
                financial_status=None,
                cqs_symbol=None,
                nasdaq_symbol=None,
                optionable=True,
            ),
        ),
    )


def _record(computed_at, cases: int = 90) -> TrackRecord:
    return TrackRecord(
        trigger="popularity_surge",
        rule_version="1",
        horizon=5,
        computed_at=computed_at,
        cases=cases,
        live_cases=3,
        outcomes=77,
        share_at_2x=0.25,
        ordinary_share=0.07,
        median_multiple=0.9,
        median_excess=-0.012,
    )


async def _store(session_factory, *, snapshots=(), bars=(), universe=None, records=()) -> None:
    async with session_factory() as session:
        if snapshots:
            await PopularityRepository(session).insert_many(list(snapshots))
        if bars:
            await DailyBarRepository(session).insert_many(list(bars))
        if universe:
            await UniverseRepository(session).save(universe)
        if records:
            await TrackRecordRepository(session).upsert(list(records))
        await session.commit()


async def _history(session_factory) -> None:
    """Three months of polls, 40 mentions a day lately, and a price that swings 1% a day."""
    polls = [_snapshot(eastern_day_start(DAY - timedelta(days=100)), 10)]
    for back in range(14, 0, -1):
        start = eastern_day_start(DAY - timedelta(days=back))
        polls += [_snapshot(start + timedelta(minutes=30 * n), 40) for n in range(4)]
    polls.append(_snapshot(HIT, 100, rank=5))
    closes = [10.0 * (1 + 0.01 * (n % 2)) for n in range(len(SESSIONS))]
    bars = [_bar("GME", day, close) for day, close in zip(SESSIONS, closes, strict=True)]
    bars += [_bar("SPY", day, 500.0 + math.sin(n) * 0.01) for n, day in enumerate(SESSIONS)]
    await _store(
        session_factory,
        snapshots=polls,
        bars=bars,
        universe=_universe("GameStop Corp", HIT - timedelta(days=1)),
    )


@pytest.fixture(autouse=True)
async def _alert_channel(session_factory):
    await choose_alert_channel(session_factory)


def _worker(session_factory, fake: FakeDiscord, **options) -> SweepWorker:
    return SweepWorker(
        session_factory,
        fake,
        clock=FixedClock(),
        sweep_seconds=60,
        health=HealthTracker("bot"),
        counters=new_counters(),
        calendar=ExchangeCalendar(),
        **options,
    )


async def _insert(session_factory) -> int:
    async with session_factory() as session:
        alert_id = await AlertRepository(session).insert(_alert())
        await session.commit()
    return alert_id


async def _posted(session_factory) -> str:
    fake = FakeDiscord()
    await _insert(session_factory)
    await _worker(session_factory, fake).sweep()
    (message,) = fake.messages
    assert message.post.layout is not None
    return message.text


async def test_an_alert_shows_the_facts_read_as_of_its_poll(session_factory):
    await _history(session_factory)
    await _store(session_factory, records=[_record(HIT - timedelta(hours=12))])

    text = await _posted(session_factory)

    assert "**GME** · GameStop Corp" in text
    assert "**Mentions are at a three-month high; the price has made a notable move, up 25.0%.**" in text
    assert "100 mentions, 2.5x its normal 40" in text
    assert "its typical daily move of 1." in text
    assert "Session before (Thu Jul 2): " in text
    assert "25% of 77 cases moved 2x typical or more in 5 days" in text


async def test_a_quote_stamped_on_a_closed_day_is_the_last_sessions_move(session_factory):
    await _history(session_factory)
    async with session_factory() as session:
        await AlertRepository(session).insert(_alert(quote_time=HIT - timedelta(days=1)))  # a Sunday
        await session.commit()
    fake = FakeDiscord()

    await _worker(session_factory, fake).sweep()

    (message,) = fake.messages
    assert "Session before (Wed Jul 1): " in message.text  # not the Thursday whose move the quote carries


async def test_nothing_newer_than_the_poll_is_shown(session_factory):
    await _history(session_factory)
    later = HIT + timedelta(minutes=1)
    await _store(
        session_factory,
        snapshots=[_snapshot(later, 9_999, rank=1)],
        bars=[_bar("GME", DAY, 99.0, fetched_at=later), _bar("SPY", DAY, 900.0, fetched_at=later)],
        universe=_universe("Renamed Later Inc", later),
    )

    text = await _posted(session_factory)

    assert "9,999" not in text and "Renamed Later" not in text
    assert "GameStop Corp" in text and "Highest day in three months: 100 mentions" in text
    assert "Session before (Thu Jul 2): " in text


async def test_a_track_record_measured_after_the_poll_is_not_shown(session_factory):
    await _history(session_factory)
    await _store(session_factory, records=[_record(HIT + timedelta(minutes=1), cases=4_321)])

    text = await _posted(session_factory)

    assert "4,321" not in text and "4321" not in text and "25% of" not in text
    assert "the Track record was re-measured after this Alert's poll" in text


async def test_a_fact_that_cannot_be_read_does_not_stop_the_alert(session_factory, monkeypatch):
    async def broken(*args, **kwargs):
        raise RuntimeError("planted read fault")

    await _history(session_factory)
    monkeypatch.setattr("rs_bot.alert_facts.daily_mentions", broken)

    text = await _posted(session_factory)

    assert "100 mentions, and their history could not be read" in text
    assert "GameStop Corp" in text


async def test_with_nothing_stored_every_missing_fact_says_why(session_factory):
    text = await _posted(session_factory)

    for said in (
        "100 mentions, with too little history to say what's normal",
        "typical daily move n/a: under 120 earlier sessions to say what is typical",
        "Session before (Thu Jul 2): n/a: no bar stored for",
        "Not measured yet for this Trigger version.",
        "unavailable: no upcoming earnings date found",
    ):
        assert said in text


async def test_an_alert_sent_but_not_recorded_is_found_by_its_marker(session_factory):
    alert_id = await _insert(session_factory)
    fake = FakeDiscord()
    fake.fail_after_posting = [ConnectionError("lost")]
    worker = _worker(session_factory, fake, retry_gap_seconds=0)

    await worker.sweep()
    await worker.sweep()

    (message,) = fake.messages
    assert worker.counters["posts_reconciled_total"] == 1
    assert message.post.layout is not None and message.post.layout.marker == f"alert #{alert_id}"


async def test_an_alert_posted_as_an_embed_before_the_layout_is_still_found(session_factory):
    alert_id = await _insert(session_factory)
    async with session_factory() as session:
        assert await AlertRepository(session).mark_sending(alert_id)
        await session.commit()
    fake = FakeDiscord()
    old = discord.Embed(title="GME").set_footer(text=f"alert #{alert_id} | popularity_surge v1")
    fake.plant(Post(old), None, where=CHANNEL)
    worker = _worker(session_factory, fake)

    await worker.sweep()

    assert len(fake.messages) == 1 and worker.counters["posts_reconciled_total"] == 1


# -- the graph --------------------------------------------------------------------------------


def _reading(mark, price: float) -> IntradayReading:
    return IntradayReading(
        polled_at=mark, symbol="GME", price=price, previous_close=10.0, volume=1, quote_time=mark,
        origin=ReadingOrigin.LIVE,
    )


async def _readings(session_factory, readings) -> None:
    async with session_factory() as session:
        await IntradayRepository(session).insert_readings(readings)
        await session.commit()


@pytest.fixture
def row_figures(monkeypatch) -> dict:
    """The graphs of the rows as drawn, by the function that drew each."""
    drawn = {}
    for name in ("recent_figure", "change_figure"):
        original = getattr(rs_bot.chart, name)

        def keep(symbol, graph, name=name, original=original):
            drawn[name] = original(symbol, graph)
            return drawn[name]

        monkeypatch.setattr(rs_bot.chart, name, keep)

    return drawn


def _row_images(message) -> dict:
    return {row.label: row.graph for row in message.post.layout.rows if row.graph is not None}


async def test_the_activity_row_shows_mentions_above_price_over_five_days(session_factory, row_figures):
    await _history(session_factory)
    marks = session_marks(ExchangeCalendar(), DAY)
    before = previous_session(ExchangeCalendar(), DAY)
    later = [mark for mark in marks if mark > HIT]
    await _readings(
        session_factory,
        [_reading(mark, 11.0) for mark in session_marks(ExchangeCalendar(), before)]
        # The second mark of the Alert's day was missed.
        + [_reading(marks[0], 12.0), _reading(marks[2], 12.5), _reading(later[0], 99.0)],
    )
    await _store(session_factory, snapshots=[_snapshot(HIT + timedelta(minutes=30), 9_999, rank=1)])
    fake = FakeDiscord()
    await _insert(session_factory)

    await _worker(session_factory, fake).sweep()

    (message,) = fake.messages
    recent = row_figures["recent_figure"]
    mentions, price = recent.axes
    assert mentions.get_position().y0 > price.get_position().y1
    said = mentions.lines[0].get_ydata()
    assert max(value for value in said if not math.isnan(value)) == 100
    assert any(math.isnan(value) for value in said)  # missed polls break the line
    assert [patch for patch in mentions.patches if patch.get_hatch()]
    assert _marked(mentions)[1:] == (100, "100")
    days = [list(line.get_ydata()) for line in price.lines if len(line.get_ydata()) > 2]
    assert days[0] == [11.0] * len(session_marks(ExchangeCalendar(), before))
    today = days[1]
    assert (today[0], today[2]) == (12.0, 12.5) and math.isnan(today[1])
    assert 99.0 not in today and _marked(price)[1:] == (12.5, "$12.50")
    # Both panels shade the market hours of the two sessions of those days.
    for panel in (mentions, price):
        assert len([patch for patch in panel.patches if not patch.get_hatch()]) == 2
    image = _row_images(message)["Activity"]
    assert "Market hours are shaded." in image.description and "9,999" not in image.description
    assert "latest $12.50" in image.description


async def test_with_no_readings_the_mentions_show_and_the_price_pane_says_why(session_factory, row_figures):
    await _history(session_factory)
    fake = FakeDiscord()
    await _insert(session_factory)

    await _worker(session_factory, fake).sweep()

    recent = row_figures["recent_figure"]
    mentions, price = recent.axes
    assert mentions.lines
    assert not price.lines or all(len(line.get_ydata()) == 2 for line in price.lines)  # day dividers
    assert "no 15-minute\nreadings are stored" in price.texts[0].get_text()
    assert "no 15-minute readings are stored" in _row_images(fake.messages[0])["Activity"].description


async def test_the_price_response_row_shows_the_change_against_spy(session_factory, row_figures):
    await _history(session_factory)
    await _store(session_factory, bars=[_bar("GME", DAY, 99.0, fetched_at=HIT + timedelta(minutes=1))])
    fake = FakeDiscord()
    await _insert(session_factory)

    await _worker(session_factory, fake).sweep()

    change = row_figures["change_figure"]
    (panel,) = change.axes
    spy, stock = panel.lines[0], panel.lines[1]
    drawn = [value for value in stock.get_ydata() if not math.isnan(value)]
    assert drawn[0] == 0 and max(abs(value) for value in drawn) < 0.02
    assert num2date(stock.get_xdata()[-1]).date() == SESSIONS[-1]
    assert [text.get_text().split()[0] for text in panel.texts] in (["GME", "SPY"], ["SPY", "GME"])
    assert len(spy.get_ydata()) == len(stock.get_ydata())
    low, high = panel.get_ylim()
    assert high - low >= 0.2 - 1e-9  # a 1% swing does not fill the panel
    image = _row_images(fake.messages[0])["Price response"]
    assert "SPY: latest" in image.description


async def test_a_large_gain_gives_no_change_axis_below_losing_it_all(session_factory, row_figures):
    closes = [1.0] * (len(SESSIONS) - 1) + [4.0]
    await _store(session_factory, bars=[_bar("GME", day, close) for day, close in zip(SESSIONS, closes, strict=True)])
    fake = FakeDiscord()
    await _insert(session_factory)

    await _worker(session_factory, fake).sweep()

    (panel,) = row_figures["change_figure"].axes
    low, high = panel.get_ylim()
    assert low == -1 and high > 3
    assert "No SPY bars to compare with" in [text.get_text() for text in panel.texts]


@pytest.mark.parametrize(
    ("broken", "label"), [("draw_recent_graph", "Activity"), ("draw_change_graph", "Price response")]
)
async def test_one_failed_row_graph_leaves_out_that_graph_alone(session_factory, monkeypatch, broken, label):
    def fail(*args):
        raise RuntimeError("planted graph fault")

    await _history(session_factory)
    monkeypatch.setattr(rs_bot.graphs, broken, fail)
    fake = FakeDiscord()
    await _insert(session_factory)
    worker = _worker(session_factory, fake)

    await worker.sweep()

    (message,) = fake.messages
    assert len(message.post.images) == 2 and _row_images(message)[label] == ROW_GRAPH_FAILED
    assert worker.counters["graph_failures_total"] == 1


@pytest.fixture
def figures(monkeypatch) -> list:
    """The graphs drawn, to read back the data they hold."""
    drawn = []
    original = rs_bot.chart.mentions_figure

    def keep(symbol, graph):
        assert threading.current_thread() is not threading.main_thread()
        drawn.append(original(symbol, graph))
        return drawn[-1]

    monkeypatch.setattr(rs_bot.chart, "mentions_figure", keep)
    return drawn


def _marked(panel) -> tuple:
    """The day and value of the panel's marked latest point, and its label."""
    (label,) = [text for text in panel.texts if text.get_fontweight() == "bold"]
    x, y = label.xy
    return num2date(x).date(), y, label.get_text()


def _closes(panel) -> dict:
    line = panel.lines[0]
    return {num2date(x).date(): y for x, y in zip(line.get_xdata(), line.get_ydata(), strict=True)}


async def test_an_alert_shows_its_mentions_and_closes_over_three_months(session_factory, figures):
    await _history(session_factory)
    fake = FakeDiscord()
    await _insert(session_factory)

    await _worker(session_factory, fake).sweep()

    (message,) = fake.messages
    image, *rows = message.post.images
    assert [found.filename for found in rows] == ["recent.png", "change.png"]
    assert all(found.data.startswith(b"\x89PNG") for found in message.post.images)
    (figure,) = figures
    mentions, price = figure.axes
    assert mentions.get_position().y0 > price.get_position().y1
    bars = {num2date(bar.get_center()[0]).date(): bar.get_height() for bar in mentions.containers[0]}
    assert bars == {DAY - timedelta(days=back): 40 for back in range(1, 15)} | {DAY: 100}
    assert [patch for patch in mentions.patches if patch.get_hatch()]  # the unpolled days are gaps
    (band,) = [patch for patch in mentions.patches if patch.get_label() == "usual range"]
    assert (band.get_y(), band.get_y() + band.get_height()) == (40, 40)
    assert _marked(mentions) == (DAY, 100, "100")
    closes = _closes(price)
    assert max(closes) == SESSIONS[-1] and set(closes.values()) <= {10.0, 10.1}
    assert _marked(price)[:2] == (SESSIONS[-1], closes[SESSIONS[-1]])
    low, high = price.get_ylim()
    assert high - low >= 0.2 * 10.0  # a 1% swing does not fill the panel

    # The image is shown by the post, above the note, with a description of it.
    top = message.post.layout.view().to_components()
    (item,) = top[2]["items"]
    assert item["media"]["url"] == f"attachment://{image.filename}"
    assert item["description"] == image.description
    for said in ("GME, three months to Mon Jul 6", "latest 100 on Mon Jul 6", "Usual range: 40 to 40", "Thu Jul 2"):
        assert said in image.description
    assert top[3]["content"].startswith("**Mentions are")


async def test_a_graph_shows_nothing_newer_than_the_poll(session_factory, figures):
    await _history(session_factory)
    later = HIT + timedelta(minutes=1)
    await _store(
        session_factory,
        snapshots=[_snapshot(later, 9_999, rank=1)],
        bars=[_bar("GME", DAY, 99.0, fetched_at=later), _bar("SPY", DAY, 900.0, fetched_at=later)],
    )

    await _posted(session_factory)

    mentions, price = figures[0].axes
    assert _marked(mentions)[1] == 100
    assert DAY not in _closes(price)


async def test_with_nothing_stored_the_graph_says_what_is_missing(session_factory, figures):
    await _posted(session_factory)

    mentions, price = figures[0].axes
    assert "No usual range: too little history" in [text.get_text() for text in mentions.texts]
    assert [text.get_text() for text in price.texts] == ["No closing prices stored"]


async def test_a_window_holding_a_suspected_split_has_no_price_line(session_factory, figures, row_figures):
    bars = [_bar("GME", SESSIONS[-2], 100.0, adjusted=False), _bar("GME", SESSIONS[-1], 10.0, adjusted=False)]
    await _store(session_factory, bars=bars)
    fake = FakeDiscord()
    await _insert(session_factory)

    await _worker(session_factory, fake).sweep()

    _, price = figures[0].axes
    assert not price.lines
    assert "suspected split" in price.texts[0].get_text()
    assert all("no price line" in image.description for image in fake.messages[0].post.images if image.filename != "recent.png")
    change = row_figures["change_figure"]
    assert not change.axes[0].lines
    assert "suspected split" in change.axes[0].texts[0].get_text()


@pytest.mark.parametrize("broken", ["rs_bot.graphs.mention_history", "rs_bot.graphs.draw_mentions_graph"])
async def test_a_graph_that_cannot_be_read_or_drawn_is_left_out(session_factory, monkeypatch, caplog, broken):
    def fail(*args, **kwargs):
        raise RuntimeError("planted graph fault")

    await _history(session_factory)
    monkeypatch.setattr(broken, fail)
    fake = FakeDiscord()
    await _insert(session_factory)
    worker = _worker(session_factory, fake)

    await worker.sweep()

    (message,) = fake.messages
    assert [image.filename for image in message.post.images] == ["recent.png", "change.png"]
    assert message.post.layout.graph == GRAPH_FAILED
    assert "**Mentions are at a three-month high" in message.text
    assert worker.counters["graph_failures_total"] == 1
    assert "could not show the graph of the Alert or reply on GME" in caplog.text


async def test_an_alert_does_not_wait_for_a_late_graph(session_factory, monkeypatch):
    finish = threading.Event()

    def stuck(*args):
        finish.wait(30)
        return b""

    monkeypatch.setattr(rs_bot.graphs, "GRAPH_SECONDS", 0.5)
    for name in ("draw_mentions_graph", "draw_recent_graph", "draw_change_graph", "draw_sizes_graph"):
        monkeypatch.setattr(rs_bot.graphs, name, stuck)
    fake = FakeDiscord()
    await _store(session_factory, records=[_spread_record()])
    await _insert(session_factory)
    worker = _worker(session_factory, fake)
    try:
        async with asyncio.timeout(10):
            await worker.sweep()
        assert not finish.is_set()
    finally:
        finish.set()

    (message,) = fake.messages
    assert message.post.images == ()
    assert (message.text.count(GRAPH_LATE), message.text.count(ROW_GRAPH_LATE)) == (1, 3)
    assert worker.counters["graph_failures_total"] == 4


async def test_a_post_discord_refuses_with_its_image_goes_once_without_it(session_factory, notices):
    fake = FakeDiscord()
    fake.attach_failure = _refusal(discord.HTTPException, 413)
    alert_id = await _insert(session_factory)
    worker = _worker(session_factory, fake)

    await worker.sweep()
    await worker.sweep()

    (message,) = fake.messages
    assert message.post.images == () and GRAPH_REFUSED in message.text
    assert message.post.layout.marker == f"alert #{alert_id}"
    assert (worker.counters["discord_posts_total"], worker.counters["post_failures_total"]) == (1, 0)
    assert notices == []


async def test_without_attach_files_alerts_and_reports_ping_the_operator_once(session_factory, notices):
    fake = FakeDiscord()
    fake.attach_failure = _refusal(discord.Forbidden, 403)
    async with session_factory() as session:
        for alert in (_alert(), _alert().model_copy(update={"symbol": "AMC"})):
            await AlertRepository(session).insert(alert)
        await session.commit()

    await _worker(session_factory, fake).sweep()

    assert [GRAPH_REFUSED in message.text for message in fake.messages] == [True, True]
    assert len(fake.reports) == 2
    (ping,) = notices
    assert "Attach Files" in ping


def _refusal(kind: type[discord.HTTPException], status: int) -> discord.HTTPException:
    return kind(SimpleNamespace(status=status, reason="planted"), "planted")


# -- the Track record row's graph ----------------------------------------------------------------

# A quarter of the cases at 2x typical or more, and 7% of ordinary days.
CASE_SIZES = (0.40, 0.20, 0.10, 0.05, 0.10, 0.05, 0.04, 0.03, 0.02, 0.0, 0.01)
ORDINARY_SIZES = (0.50, 0.25, 0.12, 0.06, 0.03, 0.02, 0.01, 0.01, 0.0, 0.0, 0.0)


def _spread_record(**figures) -> TrackRecord:
    record = _record(HIT - timedelta(hours=12))
    return record.model_copy(update={"case_sizes": CASE_SIZES, "ordinary_sizes": ORDINARY_SIZES} | figures)


async def _record_row_of(session_factory, record: TrackRecord):
    await _store(session_factory, records=[record])
    await _insert(session_factory)
    fake = FakeDiscord()
    worker = _worker(session_factory, fake)
    await worker.sweep()
    (message,) = fake.messages
    (row,) = [row for row in message.post.layout.rows if row.label == "Track record"]
    return row, message.post, worker


async def test_the_track_record_row_graphs_the_past_cases_against_ordinary_days(session_factory, monkeypatch):
    drawn = []
    original = rs_bot.chart.sizes_figure

    def keep(*args):
        assert threading.current_thread() is not threading.main_thread()
        drawn.append(original(*args))
        return drawn[-1]

    monkeypatch.setattr(rs_bot.chart, "sizes_figure", keep)

    row, post, _ = await _record_row_of(session_factory, _spread_record(no_move_size=2))

    assert row.graph in post.images and row.graph.filename == "sizes.png"
    assert row.graph.data.startswith(b"\x89PNG")
    assert "75 past cases" in row.graph.description
    assert "2x or more: 25% and 7%." in row.graph.description
    (panel,) = drawn[0].axes
    assert [bar.get_height() for bar in panel.patches[: len(CASE_SIZES)]] == list(CASE_SIZES)
    assert list(panel.patches[len(CASE_SIZES)].get_data().values) == list(ORDINARY_SIZES)
    assert panel.texts[0].get_text() == "2x or more\ncases 25%\nordinary 7%"
    assert panel.get_title(loc="left") == "Size of the 5-day move, as of Jul 5"
    assert [label.get_text() for label in panel.get_xticklabels()] == ["0x", "1x", "2x", "3x", "4x", "5x+"]


@pytest.mark.parametrize(
    ("figures", "line"),
    [
        ({"case_sizes": None, "ordinary_sizes": None}, SIZES_NOT_MEASURED),
        ({"outcomes": 29}, TOO_FEW_SIZES),
        ({"no_move_size": 48}, TOO_FEW_SIZES),
    ],
)
async def test_a_track_record_row_without_its_graph_says_why(session_factory, figures, line):
    row, post, _ = await _record_row_of(session_factory, _spread_record(**figures))

    assert row.graph == line
    assert "live" in row.text  # the figures stay
    assert not [image for image in post.images if image.filename == "sizes.png"]


async def test_a_spread_measured_after_the_poll_is_not_drawn(session_factory):
    row, _, _ = await _record_row_of(session_factory, _spread_record(computed_at=HIT + timedelta(minutes=1)))

    assert row.graph is None


async def test_a_track_record_graph_that_cannot_be_drawn_is_left_out(session_factory, monkeypatch, caplog):
    def broken(*args):
        raise RuntimeError("planted graph fault")

    monkeypatch.setattr(rs_bot.graphs, "draw_sizes_graph", broken)

    row, _, worker = await _record_row_of(session_factory, _spread_record())

    assert row.graph == ROW_GRAPH_FAILED
    assert worker.counters["graph_failures_total"] == 1
    assert "could not show the graph of the Alert or reply on GME: sizes.png" in caplog.text


async def test_a_fact_that_cannot_be_read_is_counted_and_the_alert_still_posts(session_factory, monkeypatch, caplog):
    def fail(*args, **kwargs):
        raise RuntimeError("planted")

    monkeypatch.setattr(rs_bot.alert_facts, "security_name", fail)
    await _history(session_factory)
    await _insert(session_factory)
    fake = FakeDiscord()
    worker = _worker(session_factory, fake)

    await worker.sweep()

    assert len(fake.messages) == 1
    assert worker.counters["fact_read_failures_total"] == 1
    assert "could not read the company name of the Alert on GME" in caplog.text
