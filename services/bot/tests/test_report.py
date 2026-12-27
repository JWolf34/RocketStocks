"""`/report`, from a typed ticker to the message sent.

The database is real, the clock fixed and every row synthetic; the interaction is a
stand-in that records what Discord would be told.
"""

import asyncio
import bisect
import logging
import math
import threading
from dataclasses import replace
from datetime import UTC, date, datetime, timedelta
from types import SimpleNamespace

import discord
import pytest
from discord import app_commands
from matplotlib.collections import LineCollection
from matplotlib.dates import num2date
from matplotlib.patches import Rectangle
from sqlalchemy import func, select

import rs_bot.chart
import rs_bot.graphs
import rs_bot.hits
import rs_bot.layout
import rs_bot.render
import rs_bot.report
from rs_analysis.options import StrikesGraph, StrikeVolume
from rs_analysis.past_hits import AROUND_DAYS, NoMove, PastHit, SurgeCase
from rs_analysis.popularity import CHART_DAYS
from rs_bot.channels import ChannelSettings
from rs_bot.commands import register_commands
from rs_bot.counters import new_counters
from rs_bot.feedback import FeedbackCommand
from rs_bot.graphs import NO_SURGE_LISTED, SIZES_NOT_MEASURED
from rs_bot.layout import (
    GRAPH_FAILED,
    GRAPH_REFUSED,
    ROW_GRAPH_FAILED,
    Layout,
    OverLimit,
    PostImage,
    Row,
    check_finished,
    check_layout,
)
from rs_bot.pings import PingRoles
from rs_bot.posting import PostingSettings
from rs_bot.render import Post, render
from rs_bot.report_command import FAILED, NO_UNIVERSE, NOT_TRACKED, ReportCommand
from rs_bot.report_share import SHARE_FAILED, ReportUses, ShareView
from rs_bot.schwab_auth import SchwabAuthFlow
from rs_bot.setup_show import SetupOverview
from rs_bot.testing import (
    FakeMessenger,
    FixedClock,
    check_message,
    post_text,
    row_texts,
    sections,
    volume_alert,
    volume_figures,
)
from rs_bot.trade import TradeCommand
from rs_domain import (
    POPULARITY_SURGE,
    VOLUME_SURGE,
    Alert,
    ChainFetchRecord,
    ChainPass,
    EarningsOrigin,
    EarningsTime,
    EscalationPayload,
    FactUnavailable,
    FetchStatus,
    IntradayPoll,
    IntradayReading,
    OpenInterest,
    Outcome,
    PopularityOrigin,
    PopularitySnapshot,
    QuotedContract,
    ReadingOrigin,
    StoredDailyBar,
    StoredEarnings,
    SurgeFacts,
    TrackRecord,
    UniverseCounts,
    UniverseListing,
    UniverseSnapshot,
    eastern_day_start,
)
from rs_persistence import (
    AlertRepository,
    AlertRow,
    ChainRepository,
    DailyBarRepository,
    EarningsSnapshotRepository,
    IntradayRepository,
    PendingAlert,
    PopularityRepository,
    ReportUseRepository,
    ReportUseRow,
    TrackRecordRepository,
    UniverseRepository,
)
from rs_query import latest_track_records
from rs_sources.calendar import ExchangeCalendar

NOW = datetime(2026, 12, 21, 15, 0, tzinfo=UTC)  # Monday, 10:00 Eastern
LAST = date(2026, 12, 18)  # the Friday before
FETCHED = datetime(2026, 12, 18, 23, 0, tzinfo=UTC)
# NOW is in a session and most tests store no intraday reading, so Price and Volume end with this.
NO_POLL = "\nToday (Mon Dec 21): no reading, no poll has run"


def sessions(count: int, end: date = LAST) -> list[date]:
    every = (end - timedelta(days=n) for n in range(count * 2))
    return [d for d in every if d.weekday() < 5][:count][::-1]


def bar(symbol: str, day: date, close: float, volume: int, **overrides) -> StoredDailyBar:
    values = {"fetched_at": FETCHED, "adjusted": True} | overrides
    return StoredDailyBar(
        symbol=symbol, session_date=day, open=close, high=close, low=close, close=close, volume=volume, **values
    )


def series(symbol: str, closes: list[float], *, end: date = LAST, volumes=None, **overrides):
    volumes = volumes or [5_900_000] * len(closes)
    return [
        bar(symbol, day, close, volume, **overrides)
        for day, close, volume in zip(sessions(len(closes), end), closes, volumes, strict=True)
    ]


def rising(count: int, last_return: float) -> list[float]:
    """Returns that alternate +-1%, then one of `last_return`."""
    closes = [40.0]
    for n in range(count - 2):
        closes.append(closes[-1] * (1.01 if n % 2 else 0.99))
    return [*closes, closes[-1] * (1 + last_return)]


async def store_bars(session_factory, *rows) -> None:
    async with session_factory() as session:
        await DailyBarRepository(session).insert_many([b for group in rows for b in group])
        await session.commit()


async def store_universe(
    session_factory, listings: dict[str, str], day: date = LAST, *, unoptionable: tuple[str, ...] = ()
) -> None:
    snapshot = UniverseSnapshot(
        snapshot_date=day,
        as_of=datetime.combine(day, datetime.min.time(), tzinfo=UTC) + timedelta(hours=22),
        counts=UniverseCounts(nasdaq_listed=1, other_listed=1, options_symbols=1, cboe_symbols=1),
        optionable_carried=False,
        listings=tuple(
            UniverseListing(
                symbol=symbol,
                security_name=name,
                exchange="Q",
                etf=False,
                financial_status=None,
                cqs_symbol=None,
                nasdaq_symbol=None,
                optionable=symbol not in unoptionable,
            )
            for symbol, name in listings.items()
        ),
    )
    async with session_factory() as session:
        await UniverseRepository(session).save(snapshot)
        await session.commit()


def polls(day: date, count: int = 48) -> list[datetime]:
    """The first `count` half-hour boundaries of an Eastern day."""
    start = eastern_day_start(day)
    return [start + timedelta(minutes=30 * n) for n in range(count)]


def baseline_polls() -> list[datetime]:
    return [at for back in range(14, 0, -1) for at in polls(NOW.date() - timedelta(days=back), 4)]


def snapshot(at: datetime, ticker: str, rank: int, mentions: int) -> PopularitySnapshot:
    return PopularitySnapshot(
        polled_at=at,
        ticker=ticker,
        rank=rank,
        mentions=mentions,
        upvotes=1,
        rank_24h_ago=None,
        mentions_24h_ago=None,
        fetched_at=at + timedelta(seconds=30),
        origin=PopularityOrigin.LIVE,
    )


async def store_popularity(session_factory, *groups) -> None:
    async with session_factory() as session:
        await PopularityRepository(session).insert_many([s for group in groups for s in group])
        await session.commit()


def listing(ticker: str, ats: list[datetime], rank: int, mentions: int) -> list[PopularitySnapshot]:
    return [snapshot(at, ticker, rank, mentions) for at in ats]


def stamp(at: datetime) -> str:
    return f"<t:{int(at.timestamp())}:f> (<t:{int(at.timestamp())}:R>)"


def missing_permissions() -> discord.Forbidden:
    return discord.Forbidden(SimpleNamespace(status=403, reason="Forbidden"), "Missing Permissions")


class Interaction:
    def __init__(self, member: int = 7, channel: "Channel | None" = None) -> None:
        self.calls: list[tuple[str, dict]] = []
        self.user = SimpleNamespace(id=member, mention=f"<@{member}>")
        self.channel = channel or Channel()
        self.response = SimpleNamespace(defer=self._defer, edit_message=self._edit)
        self.followup = SimpleNamespace(send=self._send)
        self.message = Message()

    async def _defer(self, **kwargs) -> None:
        self.calls.append(("defer", kwargs))

    async def _edit(self, **kwargs) -> None:
        self.calls.append(("edit", kwargs))

    async def _send(self, content: str | None = None, **kwargs) -> "Message":
        check_message(kwargs)
        self.calls.append(("send", {"content": content, **kwargs}))
        return self.message


class Message:
    """The private answer, as far as it can be edited."""

    def __init__(self) -> None:
        self.edits: list[dict] = []

    async def edit(self, **kwargs) -> None:
        self.edits.append(kwargs)


class Channel:
    """The channel or thread the command was run in."""

    def __init__(self) -> None:
        self.posts: list[dict] = []
        self.refuses = False
        self.refuses_files = False
        self.fails = False
        self.attempts: list[dict] = []

    async def send(self, **kwargs) -> None:
        self.attempts.append(kwargs)
        check_message(kwargs)
        await asyncio.sleep(0)  # so a second tap can arrive while the first is posting
        if self.fails:
            raise discord.DiscordServerError(SimpleNamespace(status=502, reason="Bad Gateway"), "")
        if self.refuses or (self.refuses_files and "files" in kwargs):
            raise missing_permissions()
        self.posts.append(kwargs)


async def report(
    session_factory, ticker: str, now: datetime = NOW, counters: dict[str, int] | None = None
) -> dict:
    """What `/report ticker` answered, having checked that only the caller sees it."""
    interaction = Interaction()
    command = ReportCommand(session_factory, FixedClock(now), new_counters() if counters is None else counters, calendar=ExchangeCalendar())
    await command.run(interaction, ticker)
    (first, deferred), (second, sent) = interaction.calls
    assert (first, deferred) == ("defer", {"ephemeral": True, "thinking": True})
    assert second == "send" and sent["ephemeral"] is True
    return sent


def layout_of(sent: dict) -> Layout:
    """The parts of the Report `/report` answered with."""
    return sent["view"]._layout


def shown(sent: dict) -> str:
    """Everything the answer shows a reader, rows opened."""
    return post_text(Post(layout=layout_of(sent)))


def title(sent: dict) -> str:
    return layout_of(sent).panel.split("\n")[0]


def fields(sent: dict) -> dict[str, str]:
    return sections(layout_of(sent))


def row(sent: dict, label: str) -> Row:
    return next(r for r in layout_of(sent).rows if r.label == label)


def note(sent: dict) -> list[str]:
    return layout_of(sent).note.split("\n")


def section(sent: dict, title: str) -> tuple[str, str]:
    return next((name, value) for name, value in fields(sent).items() if name.startswith(title))


@pytest.fixture
async def universe(session_factory):
    await store_universe(
        session_factory,
        {"ABCD": "Example Corp", "BRK.B": "Sample Holdings", "SPY": "Index Fund", "NEWC": "Newcomer Inc"},
    )
    return session_factory


async def test_the_report_shows_the_stock_its_price_moves_and_its_volume(universe):
    closes = rising(261, 0.03)
    await store_bars(
        universe,
        series("ABCD", closes, volumes=[5_900_000] * 260 + [18_400_000]),
        series("SPY", [100.0] * 260 + [101.0]),
    )

    sent = await report(universe, "ABCD")

    assert title(sent) == "**ABCD** · Example Corp"
    assert list(fields(sent)) == [
        "Popularity",
        f"Price (closed Fri Dec 18 at ${closes[-1]:,.2f})",
        "Volume (Fri Dec 18)",
        "Options",
        "Past hits",
    ]
    price = section(sent, "Price")[1]
    table = price.removesuffix(NO_POLL).split("\n")
    assert table[0] == table[-1] == "```"
    assert table[1].split() == ["move", "vs", "SPY", "x", "typical"]
    assert table[2].split() == ["1d", "+3.0%", "+2.0%", "1.3x"]
    assert [row.split()[0] for row in table[3:5]] == ["5d", "20d"]
    assert max(len(row) for row in table) <= 30  # a phone's code block
    assert section(sent, "Volume")[1] == "18.4M shares, 3.1x its normal 5.9M" + NO_POLL
    text = shown(sent)
    assert "Unusual" not in text
    assert sent["files"][0].fp.read().startswith(b"\x89PNG")
    assert [r.label for r in layout_of(sent).rows] == ["Popularity", "Price and volume", "Options", "Past hits"]


@pytest.mark.parametrize("typed", ["brk.b", " $BRK.B ", "BRK/B", "brk-b", "$brk/b"])
async def test_the_ticker_is_normalised(universe, typed):
    sent = await report(universe, typed)
    assert title(sent) == "**BRK.B** · Sample Holdings"


async def test_no_stored_universe_is_said_as_that(session_factory):
    assert (await report(session_factory, "ABCD"))["content"] == NO_UNIVERSE


async def test_a_stock_outside_the_latest_universe_is_not_tracked(universe):
    await store_universe(universe, {"GONE": "Left Since"}, day=date(2026, 12, 17))

    for ticker in ("ZZZZ", "GONE"):
        sent = await report(universe, ticker)
        assert (sent["content"], "view" in sent) == (NOT_TRACKED, False)


async def test_a_stock_with_nothing_stored_says_so_in_every_section(universe):
    sent = await report(universe, "ABCD")
    assert fields(sent) == {
        "Popularity": "No Popularity is stored for this stock.",
        "Price": "No daily bars are stored for this stock." + NO_POLL,
        "Volume": "No daily bars are stored for this stock." + NO_POLL,
        "Options": "No options chain is stored for this stock.",
        "Past hits": "P Popularity surge: none stored\nV Volume surge: none stored",
    }


async def test_too_little_history_is_named_for_each_number(universe):
    await store_bars(universe, series("NEWC", [10.0, 11.0]), series("SPY", [100.0] * 30))

    sent = await report(universe, "NEWC")

    price = section(sent, "Price")[1]
    assert price.split("\n")[2].split() == ["1d", "+10.0%", "+10.0%", "n/a"]
    assert price.split("\n")[3].split() == ["5d", "n/a", "n/a", "n/a"]
    assert "1d x typical n/a: under 120 earlier sessions to say what is typical" in price
    assert "5d, 20d move n/a: too few sessions stored" in price
    assert section(sent, "Volume")[1] == "5.9M shares; too little history to say what's normal" + NO_POLL
    assert "+0.0%" not in price


async def test_a_stock_behind_spy_says_how_many_sessions(universe):
    await store_bars(
        universe,
        series("ABCD", [10.0] * 30, end=date(2026, 12, 15)),
        series("SPY", [100.0] * 40),
    )

    name, price = section(await report(universe, "ABCD"), "Price")

    assert name == "Price (closed Tue Dec 15 at $10.00)"
    assert "Its last bar is 3 sessions behind SPY's." in price


async def test_a_suspected_unadjusted_split_is_not_shown_as_a_move(universe):
    await store_bars(
        universe,
        series("ABCD", [100.0] * 29 + [50.0], adjusted=False),
        series("SPY", [100.0] * 30),
    )

    sent = await report(universe, "ABCD")

    assert "1d, 5d, 20d move n/a: suspected unadjusted split" in section(sent, "Price")[1]
    assert "-50" not in section(sent, "Price")[1]
    assert section(sent, "Volume")[1] == "5.9M shares; its normal is n/a: suspected unadjusted split" + NO_POLL


async def test_spys_own_report_shows_its_moves_and_no_benchmark(universe):
    await store_bars(universe, series("SPY", rising(200, 0.02)))

    price = section(await report(universe, "SPY"), "Price")[1]

    assert price.split("\n")[1].split() == ["move"]
    assert price.split("\n")[2].split() == ["1d", "+2.0%"]
    assert "SPY is the benchmark, so there is nothing to compare it with." in price


async def test_nothing_newer_than_the_as_of_time_is_read(universe):
    evening = NOW + timedelta(hours=8)
    await store_bars(
        universe,
        series("ABCD", [10.0] * 30),
        series("SPY", [100.0] * 30),
        [bar("ABCD", NOW.date(), 20.0, 1, fetched_at=evening), bar("ABCD", date(2026, 12, 22), 30.0, 1)],
        [bar("SPY", NOW.date(), 100.0, 1, fetched_at=evening)],
    )
    await store_universe(universe, {"ABCD": "Renamed Later"}, day=NOW.date())

    built = await rs_bot.report.build_report(universe, "ABCD", NOW, counters=new_counters(), calendar=ExchangeCalendar())
    after = await report(universe, "ABCD", now=evening)

    assert built.layout.panel.split("\n")[0] == "**ABCD** · Example Corp"
    name = "Price (closed Fri Dec 18 at $10.00)"
    assert name in sections(built.layout) and "behind" not in sections(built.layout)[name]
    assert section(after, "Price")[0] == "Price (closed Mon Dec 21 at $20.00)"


async def test_a_section_that_fails_says_so_and_the_others_still_show(universe, monkeypatch, caplog):
    await store_bars(universe, series("ABCD", [10.0] * 30), series("SPY", [100.0] * 30))

    def broken(*args, **kwargs):
        raise RuntimeError("planted")

    monkeypatch.setattr(rs_bot.report, "price_reading", broken)

    sent = await report(universe, "ABCD")

    assert fields(sent)["Price"] == "This section could not be read."
    assert section(sent, "Volume")[1].startswith("5.9M shares, 1.0x")
    assert "Price section of the Report on ABCD" in caplog.text


async def test_the_ticker_is_not_logged_for_a_report_that_succeeds(universe, caplog):
    await store_bars(universe, series("ABCD", [10.0] * 30), series("SPY", [100.0] * 30))

    with caplog.at_level(logging.INFO):
        await report(universe, "abcd")
        await ReportCommand(universe, FixedClock(NOW), new_counters(), calendar=ExchangeCalendar()).suggest("abcd")

    assert "abcd" not in caplog.text.lower()


async def test_a_report_that_cannot_be_built_is_answered_and_logged_with_its_ticker(universe, monkeypatch, caplog):
    async def broken(*args, **kwargs):
        raise RuntimeError("planted")

    monkeypatch.setattr("rs_bot.report_command.build_report", broken)

    sent = await report(universe, "ABCD")

    assert sent["content"] == FAILED
    assert "/report failed for ABCD" in caplog.text


async def test_suggestions_put_symbol_matches_before_company_names(session_factory):
    await store_universe(
        session_factory,
        {
            "CAT": "Caterpillar",
            "CATO": "Cato Corp",
            "BOB": "Bobcat Holdings",
            "DOG": "Scatter_Plot Inc",
            "BRK.B": "Sample Holdings",
        },
    )
    command = ReportCommand(session_factory, FixedClock(NOW), new_counters(), calendar=ExchangeCalendar())

    found = await command.suggest("cat")

    assert [c.value for c in found] == ["CAT", "CATO", "BOB", "DOG"]
    assert found[0].name == "CAT · Caterpillar"
    assert [c.value for c in await command.suggest("$brk/")] == ["BRK.B"]
    assert [c.value for c in await command.suggest("_plot")] == ["DOG"]
    assert await command.suggest("%") == []


async def test_suggestions_stop_at_25_and_come_from_the_latest_universe(session_factory):
    await store_universe(session_factory, {"AOLD": "Gone"}, day=date(2026, 12, 17))
    await store_universe(session_factory, {f"A{n:02}": "N" * 200 for n in range(30)})

    found = await ReportCommand(session_factory, FixedClock(NOW), new_counters(), calendar=ExchangeCalendar()).suggest("a")

    assert [c.value for c in found] == [f"A{n:02}" for n in range(25)]
    assert max(len(c.name) for c in found) == 100


async def test_report_is_for_every_member_in_the_server_only(universe):
    tree = app_commands.CommandTree(discord.Client(intents=discord.Intents.default()))
    register_commands(
        tree,
        flow=SchwabAuthFlow(universe),
        pings=PingRoles(universe),
        reports=ReportCommand(universe, FixedClock(NOW), new_counters(), calendar=ExchangeCalendar()),
        trades=TradeCommand(universe, FixedClock(NOW)),
        channels=ChannelSettings(universe, FixedClock(NOW)),
        posting=PostingSettings(universe),
        overview=SetupOverview(universe, FixedClock(NOW), ops_webhook=None, admin_user_id=None),
        feedback=FeedbackCommand(FakeMessenger()),
        admin_user_id=None,
    )
    command = tree.get_command("report")
    interaction = Interaction()

    await command.callback(interaction, ticker="BRK.B")

    assert command.guild_only and command.default_permissions is None
    assert command.parameters[0].autocomplete
    assert title(interaction.calls[1][1]) == "**BRK.B** · Sample Holdings"


async def test_popularity_is_the_latest_poll_against_the_stocks_normal(universe):
    latest = NOW - timedelta(minutes=30)
    before = baseline_polls()
    await store_popularity(
        universe,
        listing("ABCD", before, rank=85, mentions=60),
        listing("OTHER", before, rank=1, mentions=900),
        # Today never counts towards normal.
        listing("ABCD", polls(NOW.date(), 4), rank=2, mentions=5000),
        [snapshot(latest, "ABCD", 12, 340)],
    )

    sent = await report(universe, "ABCD")

    assert next(iter(fields(sent))) == "Popularity"
    assert fields(sent)["Popularity"].split("\n") == [
        f"As of {stamp(latest)}",
        "#12 with 340 mentions, 5.7x its normal 60",
        "Normal rank: #85",
    ]


async def test_a_stock_absent_from_the_latest_poll_says_when_it_was_last_listed(universe):
    before = baseline_polls()
    last_listed = polls(NOW.date(), 3)[-1]
    await store_popularity(
        universe,
        listing("ABCD", [*before, last_listed], rank=85, mentions=60),
        listing("OTHER", [*before, NOW - timedelta(minutes=30)], rank=1, mentions=900),
    )

    value = fields(await report(universe, "ABCD"))["Popularity"]

    assert value.split("\n") == [
        f"As of {stamp(NOW - timedelta(minutes=30))}",
        "Not listed at the latest poll.",
        f"Last listed {stamp(last_listed)}",
        "Normal: 60 mentions",
        "Normal rank: #85",
    ]


async def test_a_stock_not_normally_discussed_has_no_multiple(universe):
    await store_popularity(
        universe,
        listing("OTHER", baseline_polls(), rank=1, mentions=900),
        [snapshot(NOW, "ABCD", 12, 340)],
    )

    value = fields(await report(universe, "ABCD"))["Popularity"]

    assert value.split("\n")[1:] == ["#12 with 340 mentions; it is not normally discussed", "Normal rank: #2"]


async def test_too_few_polls_say_there_is_too_little_history(universe):
    await store_popularity(universe, listing("ABCD", polls(date(2026, 12, 18), 47), rank=12, mentions=1))

    value = fields(await report(universe, "ABCD"))["Popularity"]

    assert value.split("\n")[1:] == ["#12 with 1 mention; too little history to say what's normal"]


@pytest.fixture
def figures(monkeypatch) -> list:
    """The figures drawn, to read back the data they hold."""
    drawn = []
    original = rs_bot.chart.candle_figure

    def keep(symbol, graph):
        assert threading.current_thread() is not threading.main_thread()
        drawn.append(original(symbol, graph))
        return drawn[-1]

    monkeypatch.setattr(rs_bot.chart, "candle_figure", keep)
    return drawn


def candles(panel) -> dict[date, tuple[float, float, bool]]:
    """Each candle's day: the bottom and top of its body, and whether it is hollow."""
    return {
        num2date(p.get_x() + p.get_width() / 2).date(): (
            p.get_y(), p.get_y() + p.get_height(), p.get_facecolor()[3] == 0
        )
        for p in panel.patches
        if isinstance(p, Rectangle) and not p.get_hatch()
    }


def heights(panel) -> dict[date, float]:
    return {num2date(bar.get_center()[0]).date(): bar.get_height() for bar in panel.containers[0]}


async def test_the_graph_draws_daily_candles_above_volume_and_mentions(universe, figures):
    today = NOW.date()
    await store_popularity(
        universe,
        # Highest reading of the day; a polled day without the stock; later than the as-of time.
        [snapshot(polls(date(2026, 12, 17), 1)[0], "ABCD", 9, 80)],
        [snapshot(polls(date(2026, 12, 17), 2)[1], "ABCD", 9, 50)],
        [snapshot(polls(date(2026, 12, 18), 1)[0], "OTHER", 1, 900)],
        [snapshot(polls(today, 1)[0], "ABCD", 9, 70), snapshot(NOW + timedelta(hours=1), "ABCD", 1, 9999)],
        [snapshot(polls(today - timedelta(days=CHART_DAYS), 1)[0], "ABCD", 1, 5555)],
    )
    earlier = sessions(100, date(2026, 12, 15))
    await store_bars(
        universe,
        [bar("ABCD", day, 10.0, 1_000) for day in earlier],
        [
            bar("ABCD", date(2026, 12, 16), 11.0, 2_000).model_copy(update={"open": 10.0, "high": 11.5, "low": 9.5}),
            bar("ABCD", date(2026, 12, 17), 10.5, 3_000).model_copy(update={"open": 11.0, "high": 11.2, "low": 10.4}),
        ],
        series("SPY", [100.0] * 100),
    )

    sent = await report(universe, "ABCD")

    [figure] = figures
    price, volume, mentions = figure.axes
    assert price.get_shared_x_axes().joined(price, volume) and price.get_shared_x_axes().joined(price, mentions)
    assert price.get_position().y0 > volume.get_position().y1 > volume.get_position().y0
    assert volume.get_position().y0 > mentions.get_position().y1
    assert price.get_title(loc="left") == "ABCD daily price"
    first = today - timedelta(days=CHART_DAYS - 1)

    drawn = candles(price)
    assert min(drawn) >= first and max(drawn) == date(2026, 12, 17)
    assert LAST not in drawn  # SPY traded and the stock has no bar
    bottom, top, hollow = drawn[date(2026, 12, 16)]
    assert (bottom, round(top, 6), hollow) == (10.0, 11.0, True)
    bottom, top, hollow = drawn[date(2026, 12, 17)]
    assert (bottom, round(top, 6), hollow) == (10.5, 11.0, False)

    (line,) = [found for found in price.lines if found.get_label() == "20-day average"]
    average = dict(zip((num2date(x).date() for x in line.get_xdata()), line.get_ydata(), strict=True))
    assert min(average) >= first and average[date(2026, 12, 15)] == 10.0
    assert average[date(2026, 12, 16)] == pytest.approx(10.05)
    assert math.isnan(average[LAST])

    traded = heights(volume)
    assert (traded[date(2026, 12, 16)], traded[date(2026, 12, 17)]) == (2_000, 3_000)
    assert LAST not in traded and min(traded) >= first

    days = [today - timedelta(days=n) for n in range(CHART_DAYS)][::-1]
    said = heights(mentions)
    assert said == {date(2026, 12, 17): 80, date(2026, 12, 18): 0, today: 70}
    hatched = {num2date(p.get_x() + p.get_width() / 2).date() for p in mentions.patches if p.get_hatch()}
    assert hatched == set(days) - set(said)
    # The latest value of each panel is marked.
    assert [panel.texts[-1].get_text() for panel in figure.axes] == ["$10.50 on Dec 17", "3.0K", "70"]

    assert sent["files"][0].fp.read().startswith(b"\x89PNG")
    assert layout_of(sent).graph.description == (
        "ABCD, three months to Mon Dec 21. Top: daily candles between $9.50 and $11.50, latest close $10.50 "
        "on Thu Dec 17. Latest 20-day average: $10.07. Middle: daily volume, latest 3,000 shares. "
        "Bottom: mentions per day, latest 70 on Mon Dec 21. Sessions without a bar: 1. Days with no data: 89."
    )


async def test_a_graph_of_a_wide_price_range_has_no_price_below_zero(universe, figures):
    await store_bars(universe, series("ABCD", [1.0] * 29 + [20.0]), series("SPY", [100.0] * 30))

    await report(universe, "ABCD")

    [figure] = figures
    bottom, top = figure.axes[0].get_ylim()
    assert bottom == 0 and top > 20


async def test_a_graph_holding_a_suspected_split_has_no_price(universe, figures):
    await store_bars(
        universe,
        series("ABCD", [100.0] * 29 + [50.0], adjusted=False),
        series("SPY", [100.0] * 30),
    )

    sent = await report(universe, "ABCD")

    [figure] = figures
    price = figure.axes[0]
    assert not price.patches and not price.lines and not price.collections
    assert price.texts[-1].get_text() == "No price candles: the stored prices\nhold a suspected split"
    assert "no price candles, the stored prices hold a suspected split" in layout_of(sent).graph.description


async def test_a_graph_with_nothing_stored_says_what_is_missing(universe, figures):
    await report(universe, "ABCD")

    [figure] = figures
    price, volume, mentions = figure.axes
    assert price.texts[-1].get_text() == "No daily bars stored"
    assert volume.texts[-1].get_text() == "No daily volume stored"
    assert not [c for c in price.collections if isinstance(c, LineCollection)]
    assert mentions.get_title(loc="left") == "Mentions per day (hatched: no data)"


@pytest.mark.parametrize(("module", "broken"), [(rs_bot.graphs, "draw_candle_graph"), (rs_bot.graphs, "candle_graph")])
async def test_a_graph_that_cannot_be_read_or_drawn_is_left_out(universe, monkeypatch, caplog, module, broken):
    def fail(*args, **kwargs):
        raise RuntimeError("planted")

    monkeypatch.setattr(module, broken, fail)

    sent = await report(universe, "ABCD")

    assert [file.filename for file in sent["files"]] == ["recent.png", "change.png"]
    assert layout_of(sent).graph == GRAPH_FAILED
    assert list(fields(sent)) == ["Popularity", "Price", "Volume", "Options", "Past hits"]
    assert "draw the graph of the Report on ABCD" in caplog.text


def row_images(sent: dict) -> dict[str, PostImage]:
    return {r.label: r.graph for r in layout_of(sent).rows if isinstance(r.graph, PostImage)}


async def test_the_popularity_and_price_rows_each_hold_a_graph(universe):
    await store_bars(universe, series("ABCD", rising(100, 0.01)), series("SPY", [100.0] * 100))

    sent = await report(universe, "ABCD")

    graphs = row_images(sent)
    assert list(graphs) == ["Popularity", "Price and volume"]
    assert [file.filename for file in sent["files"]] == ["report.png", "recent.png", "change.png"]
    assert "no 15-minute readings are stored" in graphs["Popularity"].description
    assert "SPY: latest +0.0%" in graphs["Price and volume"].description


async def test_spys_own_report_draws_no_comparison_with_itself_and_says_so(universe):
    await store_bars(universe, series("SPY", rising(100, 0.01)))

    sent = await report(universe, "SPY")

    said = row_images(sent)["Price and volume"].description
    assert "SPY is the benchmark, so there is nothing to compare it with." in said
    assert said.count("SPY: latest") == 1


@pytest.mark.parametrize(
    ("broken", "label"), [("draw_recent_graph", "Popularity"), ("draw_change_graph", "Price and volume")]
)
async def test_one_failed_row_graph_is_left_out_alone_and_counted(universe, monkeypatch, broken, label):
    def fail(*args):
        raise RuntimeError("planted")

    monkeypatch.setattr(rs_bot.graphs, broken, fail)
    counters = new_counters()

    sent = await report(universe, "ABCD", counters=counters)

    assert row(sent, label).graph == ROW_GRAPH_FAILED
    assert len(sent["files"]) == 2 and counters["report_part_failures_total"] == 1


def a_report(*, graph: PostImage | None = None) -> Post:
    """A finished Report with next to nothing in it."""
    layout = Layout(
        header="**ABCD** Report",
        panel="**ABCD**",
        colour=discord.Colour.light_grey(),
        note="note",
        rows=(Row("Popularity", "finding", "text"),),
        as_of=("Report as of now",),
        marker=None,
        graph=graph,
        paper_trade="ABCD",
    )
    return Post(layout=layout, images=layout.images)


def test_a_report_with_an_image_sends_it_as_a_fresh_file_each_time():
    finished = a_report(graph=PostImage("report.png", b"png bytes", None))

    first, second = finished.message(), finished.message()

    assert first.keys() == {"view", "files"}
    assert first["files"][0] is not second["files"][0]
    assert first["files"][0].fp.read() == second["files"][0].fp.read() == b"png bytes"
    assert a_report().message().keys() == {"view"}


def test_a_post_sends_each_of_its_images_with_its_own_text_description():
    images = (PostImage("one.png", b"one", "Mentions per day"), PostImage("two.png", b"two", "Price"))

    files = Post(discord.Embed(), images).message()["files"]

    assert [(file.filename, file.description, file.fp.read()) for file in files] == [
        ("one.png", "Mentions per day", b"one"),
        ("two.png", "Price", b"two"),
    ]


async def uses(session_factory) -> list[tuple[int, datetime, bool]]:
    async with session_factory() as session:
        rows = await session.scalars(select(ReportUseRow).order_by(ReportUseRow.id))
        return [(r.discord_user_id, r.used_at, r.shared) for r in rows]


PAPER_TRADE = ("Paper trade", "paper-trade:ABCD")


def buttons(view: discord.ui.LayoutView) -> list[tuple[str, str]]:
    """Each button's label and, for Paper trade, the id that names its stock."""
    return [
        (b.label, b.custom_id if b.label == "Paper trade" else "")
        for b in view.walk_children()
        if isinstance(b, discord.ui.Button)
    ]


def parts(view: discord.ui.LayoutView) -> list[dict]:
    """The post as sent, without its buttons."""
    return [part for part in view.to_components() if part["type"] != discord.ComponentType.action_row.value]


def assert_share_removed(tapped: Interaction, view: ShareView) -> None:
    """The one edit of the private answer took Share away and left the Report and Paper trade."""
    ((what, kwargs),) = tapped.calls
    assert (what, sorted(kwargs)) == ("edit", ["attachments", "view"])
    assert buttons(kwargs["view"]) == [PAPER_TRADE]
    assert parts(kwargs["view"]) == parts(view)
    images = view._report.images
    assert [file.filename for file in kwargs["attachments"]] == [image.filename for image in images]


async def tap(view: ShareView, interaction: Interaction) -> None:
    assert view.share.label == "Share"
    await view.share.callback(interaction)


async def test_share_posts_the_same_report_where_the_command_was_run(universe, figures):
    await store_bars(universe, series("ABCD", [10.0] * 30), series("SPY", [100.0] * 30))
    sent = await report(universe, "ABCD")
    image = sent["files"][0].fp.read()
    sent["files"][0].close()  # as sending it does
    await store_bars(universe, [bar("ABCD", NOW.date(), 99.0, 1)])  # a rebuild would show this
    thread = Channel()
    tapped = Interaction(channel=thread)

    await tap(sent["view"], tapped)

    (post,) = thread.posts
    assert post["content"] is None
    top, *rest = parts(post["view"])
    assert (top["content"], rest) == ("Shared by <@7>", parts(sent["view"]))
    assert image.startswith(b"\x89PNG") and post["files"][0].fp.read() == image
    assert len(figures) == 1  # the graph is not drawn again
    assert await uses(universe) == [(7, NOW, True)]
    assert post["silent"] is True
    assert buttons(post["view"]) == [PAPER_TRADE]
    mentions = post["allowed_mentions"]
    assert (mentions.everyone, mentions.users, mentions.roles, mentions.replied_user) == (False,) * 4
    assert_share_removed(tapped, sent["view"])
    assert sent["view"].is_finished()


async def test_share_posts_the_same_image(universe):
    view = ShareView(a_report(graph=PostImage("report.png", b"png bytes", None)), ReportUses(universe))
    view.use_id.set_result(None)
    tapped = Interaction()

    await tap(view, tapped)

    assert tapped.channel.posts[0]["files"][0].fp.read() == b"png bytes"


async def test_a_graph_discord_refuses_leaves_the_post_with_share_and_one_use(universe, caplog):
    class Refusing(Interaction):
        async def _send(self, content: str | None = None, **kwargs) -> Message:
            if "files" in kwargs:
                raise missing_permissions()
            return await super()._send(content, **kwargs)

    interaction = Refusing()

    await ReportCommand(universe, FixedClock(NOW), new_counters(), calendar=ExchangeCalendar()).run(interaction, "ABCD")

    _, (_, sent) = interaction.calls  # the defer and one answer
    assert "files" not in sent and sent["ephemeral"] is True
    assert buttons(sent["view"]) == [("Share", ""), PAPER_TRADE]
    assert layout_of(sent).graph == GRAPH_REFUSED
    assert list(fields(sent)) == ["Popularity", "Price", "Volume", "Options", "Past hits"]
    assert "could not attach the graph of the Report on ABCD" in caplog.text
    assert await uses(universe) == [(7, NOW, False)]

    tapped = Interaction()
    await tap(sent["view"], tapped)

    (post,) = tapped.channel.attempts  # the graph is not tried again
    assert parts(post["view"])[1:] == parts(sent["view"]) and "files" not in post
    assert buttons(post["view"]) == [PAPER_TRADE]
    assert await uses(universe) == [(7, NOW, True)]


async def test_share_without_attach_files_posts_the_text_once(universe, caplog):
    sent = await report(universe, "ABCD")
    channel = Channel()
    channel.refuses_files = True
    first, second = Interaction(channel=channel), Interaction(channel=channel)

    await asyncio.gather(tap(sent["view"], first), tap(sent["view"], second))

    (post,) = channel.posts
    assert "files" not in post
    text = post_text(Post(layout=layout_of(sent).without_images()))
    assert GRAPH_REFUSED in text
    assert [p["content"] for p in post["view"].to_components() if p["type"] == 10][0] == "Shared by <@7>"
    assert GRAPH_REFUSED in [p.get("content") for p in post["view"].to_components()]
    assert post["silent"] is True
    assert layout_of(sent).images  # the private answer still has its graph
    assert_share_removed(first, sent["view"])
    assert "could not share a Report with its graph" in caplog.text
    assert "ABCD" not in caplog.text
    assert await uses(universe) == [(7, NOW, True)]


async def test_a_share_that_may_have_posted_is_not_sent_again(universe):
    sent = await report(universe, "ABCD")
    tapped = Interaction()
    tapped.channel.fails = True

    await tap(sent["view"], tapped)

    assert len(tapped.channel.attempts) == 1
    assert tapped.calls[-1] == ("send", {"content": SHARE_FAILED, "ephemeral": True})
    assert await uses(universe) == [(7, NOW, False)]


async def test_a_double_tap_shares_once(universe):
    await store_bars(universe, series("ABCD", [10.0] * 30), series("SPY", [100.0] * 30))
    view = (await report(universe, "ABCD"))["view"]
    channel = Channel()
    first, second = Interaction(channel=channel), Interaction(channel=channel)

    await asyncio.gather(tap(view, first), tap(view, second))

    assert len(channel.posts) == 1
    assert second.calls == [("defer", {})]


async def test_the_button_goes_away_before_discords_limit(universe):
    interaction = Interaction()
    await ReportCommand(universe, FixedClock(NOW), new_counters(), calendar=ExchangeCalendar()).run(interaction, "ABCD")
    view = interaction.calls[1][1]["view"]

    await view.on_timeout()

    assert 10 * 60 < view.timeout < 15 * 60
    (edit,) = interaction.message.edits
    assert buttons(edit["view"]) == [PAPER_TRADE]
    assert parts(edit["view"]) == parts(view)


async def test_a_paper_trade_press_does_not_put_off_the_share_buttons_expiry(universe):
    view = (await report(universe, "ABCD"))["view"]

    def press(button: discord.ui.Button) -> SimpleNamespace:
        return SimpleNamespace(data={"custom_id": button.custom_id})

    share, paper_trade = (item for item in view.walk_children() if isinstance(item, discord.ui.Button))
    assert await view.interaction_check(press(share)) is True
    assert await view.interaction_check(press(paper_trade)) is False


@pytest.mark.parametrize("stored", [True, False])
async def test_the_untracked_and_no_universe_answers_have_no_button_and_are_no_use(session_factory, stored):
    if stored:
        await store_universe(session_factory, {"ABCD": "Example Corp"})

    sent = await report(session_factory, "ZZZZ")

    assert "view" not in sent
    assert await uses(session_factory) == []


async def test_each_report_shown_is_one_row_and_sharing_marks_it(universe):
    later = NOW + timedelta(minutes=5)
    first = await report(universe, "ABCD")
    command = ReportCommand(universe, FixedClock(later), new_counters(), calendar=ExchangeCalendar())
    other = Interaction(member=8)
    await command.run(other, "BRK.B")

    assert await uses(universe) == [(7, NOW, False), (8, later, False)]

    await tap(first["view"], Interaction())

    assert await uses(universe) == [(7, NOW, True), (8, later, False)]


async def test_the_usage_record_holds_no_ticker_and_neither_does_the_log(universe, caplog):
    with caplog.at_level(logging.INFO):
        sent = await report(universe, "BRK.B")
        await tap(sent["view"], Interaction())

    assert set(ReportUseRow.__table__.columns.keys()) == {"id", "discord_user_id", "used_at", "shared"}
    assert "BRK" not in caplog.text


async def test_a_use_that_cannot_be_recorded_still_shows_and_shares(universe, monkeypatch, caplog):
    async def broken(*args, **kwargs):
        raise RuntimeError("planted")

    monkeypatch.setattr(ReportUseRepository, "record", broken)

    sent = await report(universe, "ABCD")
    tapped = Interaction()
    await tap(sent["view"], tapped)

    assert title(sent) == "**ABCD** · Example Corp"
    assert len(tapped.channel.posts) == 1
    assert "could not record a use of /report" in caplog.text
    assert "ABCD" not in caplog.text


async def test_a_share_that_cannot_be_recorded_is_still_posted(universe, monkeypatch, caplog):
    async def broken(*args, **kwargs):
        raise RuntimeError("planted")

    monkeypatch.setattr(ReportUseRepository, "mark_shared", broken)
    sent = await report(universe, "ABCD")
    tapped = Interaction()

    await tap(sent["view"], tapped)

    assert len(tapped.channel.posts) == 1
    assert_share_removed(tapped, sent["view"])
    assert "could not record that a Report was shared" in caplog.text
    assert await uses(universe) == [(7, NOW, False)]


async def test_a_share_discord_refuses_is_said_privately_and_logged_without_the_ticker(universe, caplog):
    sent = await report(universe, "ABCD")
    tapped = Interaction()
    tapped.channel.refuses = True

    await tap(sent["view"], tapped)

    assert tapped.calls[-1] == ("send", {"content": SHARE_FAILED, "ephemeral": True})
    assert "could not share a Report" in caplog.text
    assert "ABCD" not in caplog.text
    assert await uses(universe) == [(7, NOW, False)]


SPREAD = (0.45, 0.20, 0.05, 0.05, 0.10, 0.05, 0.04, 0.03, 0.02, 0.0, 0.01)


# -- past hits and the Track records ----------------------------------------------------------


def outcomes(day: date, *excess: float, symbol: str = "ABCD", version: str = "2") -> list[Outcome]:
    """A measured case: one Outcome per excess move given, at 1, 5 then 20 days."""
    hit = eastern_day_start(day) + timedelta(hours=11)
    after = [d for d in sessions(200, date(2027, 3, 1)) if d > day]
    return [
        Outcome(
            trigger=POPULARITY_SURGE, rule_version=version, symbol=symbol, day=day, horizon=horizon,
            case_at=hit, hit_at=hit, live=False, entry_session=after[0], exit_session=after[horizon - 1],
            stock_return=move, benchmark_return=0.0, excess_return=move,
        )
        for horizon, move in zip((1, 5, 20), excess, strict=False)
    ]


async def measured(session_factory, *cases: list[Outcome], at: datetime = FETCHED + timedelta(hours=1),
                   version: str = "2", count: int = 40, trigger: str = POPULARITY_SURGE,
                   kinds: tuple[str, ...] = ("",), **figures) -> None:
    """What the nightly job of `version` stored: its Outcomes and Track record of each kind."""
    async with session_factory() as session:
        repo = TrackRecordRepository(session)
        await repo.replace_outcomes(trigger, version, [o for case in cases for o in case])
        await repo.upsert(
            [
                TrackRecord(
                    trigger=trigger, rule_version=version, kind=kind, horizon=horizon, computed_at=at,
                    cases=count, live_cases=2, outcomes=count, share_at_2x=0.25, ordinary_share=0.1,
                    median_multiple=1.4, median_excess=0.012, **figures,
                )
                for kind in kinds
                for horizon in (1, 5, 20)
            ]
        )
        await session.commit()


async def posted(session_factory, day: date, symbol: str = "ABCD", version: str = "2") -> None:
    hit = eastern_day_start(day) + timedelta(hours=9)
    async with session_factory() as session:
        repo = AlertRepository(session)
        alert_id = await repo.insert(
            Alert(symbol=symbol, trigger=POPULARITY_SURGE, triggered_at=hit, rule_version=version)
        )
        await repo.mark_posted(alert_id, 1000 + alert_id, hit + timedelta(minutes=1))
        await session.commit()


async def spy_bars(session_factory, end: date = LAST) -> None:
    await store_bars(session_factory, series("SPY", [100.0] * 80, end=end))


def hit_rows(sent: dict) -> list[list[str]]:
    lines = section(sent, "Past hits")[1].split("\n")
    opens = lines.index("```")
    table = lines[opens + 1 : lines.index("```", opens + 1)]
    assert max(len(row) for row in table) <= 30  # a phone's code block
    return [row.split() for row in table]


def totals(sent: dict) -> list[str]:
    return section(sent, "Past hits")[1].split("\n")[:2]


async def test_the_latest_five_past_hits_are_listed_with_their_moves(universe):
    await spy_bars(universe)
    await store_popularity(universe, listing("OTHER", polls(date(2026, 3, 3), 1), rank=1, mentions=9))
    days = [date(2026, 10, d) for d in (1, 5, 6, 7)] + [date(2026, 11, 12)]
    await measured(
        universe,
        outcomes(date(2026, 9, 3), 0.04, 0.011, -0.062),
        *[outcomes(day, 0.01, 0.02, 0.03) for day in days[:-1]],
        outcomes(days[-1], -0.008, -0.032, 1.5),
        outcomes(date(2026, 11, 12), 0.5, symbol="NEWC"),
    )
    await posted(universe, date(2026, 11, 12))
    await posted(universe, date(2026, 12, 17))  # not measured yet

    sent = await report(universe, "ABCD")

    name, value = section(sent, "Past hits")
    assert name == "Past hits (moves vs SPY after each)"
    assert hit_rows(sent) == [
        ["1d", "5d", "20d"],
        ["P", "Dec", "17*", "n/a", "due", "due"],
        ["P", "Nov", "12*", "-0.8%", "-3.2%", "+150%"],
        ["P", "Oct", "7", "+1.0%", "+2.0%", "+3.0%"],
        ["P", "Oct", "6", "+1.0%", "+2.0%", "+3.0%"],
        ["P", "Oct", "5", "+1.0%", "+2.0%", "+3.0%"],
    ]
    assert totals(sent) == ["P Popularity surge: 7 since March", "V Volume surge: none stored"]
    assert value.endswith("* posted as an Alert")
    assert "median" not in value and "average" not in value


async def test_a_posted_alert_is_listed_before_anything_is_measured(universe):
    await spy_bars(universe)
    await posted(universe, LAST)

    sent = await report(universe, "ABCD")

    assert totals(sent)[0] == "P Popularity surge: 1"
    assert hit_rows(sent)[1] == ["P", "Dec", "18*", "due", "due", "due"]
    assert fields(sent)["Track record: Popularity surge"] == "Not measured yet for this Trigger version."


async def test_only_the_rule_version_most_recently_measured_is_used(universe):
    await spy_bars(universe)
    await measured(universe, outcomes(date(2026, 11, 2), 0.01, version="1"), at=FETCHED - timedelta(days=9),
                   version="1", count=99)
    await measured(universe, outcomes(date(2026, 11, 3), 0.02))

    sent = await report(universe, "ABCD")

    assert [row[:3] for row in hit_rows(sent)[1:]] == [["P", "Nov", "3"]]
    assert fields(sent)["Track record: Popularity surge"].startswith("40 cases")


async def test_a_stock_with_no_past_hit_says_so_and_has_no_track_record(universe):
    await store_popularity(universe, listing("OTHER", polls(date(2025, 3, 3), 1), rank=1, mentions=9))
    await measured(universe, outcomes(date(2026, 11, 3), 0.02, symbol="NEWC"))

    sent = await report(universe, "ABCD")

    assert fields(sent)["Past hits"] == "P Popularity surge: none since March 2025\nV Volume surge: none stored"
    assert not any(name.startswith("Track record") for name in fields(sent))


def volume_hit(day: date, *excess: float, kind: str = "volume_only", symbol: str = "ABCD") -> list[Outcome]:
    """A measured Volume surge case."""
    update = {"trigger": VOLUME_SURGE, "rule_version": "1", "kind": kind}
    return [o.model_copy(update=update) for o in outcomes(day, *excess, symbol=symbol)]


async def volume_measured(session_factory, *cases: list[Outcome], count: int = 40, **figures) -> None:
    await measured(
        session_factory, *cases, trigger=VOLUME_SURGE, version="1", count=count, kinds=("volume_only", "price_move"),
        no_move_size=1, unpriced=1, rest_of_day_cases=count, rest_of_day_median_excess=-0.003,
        rest_of_day_share_beating=0.45, **figures,
    )


async def volume_message(
    session_factory, day: date, *, price_move: bool = False, reply_to: int | None = None, symbol: str = "ABCD",
    hour: int = 11,
) -> None:
    """A posted Volume surge Alert, or with `reply_to` a posted reply."""
    hit = eastern_day_start(day) + timedelta(hours=hour)
    figures = volume_figures(price_move=price_move, polled_at=hit)
    payload = volume_alert(figures).payload
    if reply_to is not None:
        payload = EscalationPayload(polled_at=hit, first_of_trigger=True, figures=figures).model_dump(mode="json")
    async with session_factory() as session:
        repo = AlertRepository(session)
        alert_id = await repo.insert(
            Alert(
                symbol=symbol, trigger=VOLUME_SURGE, triggered_at=hit, rule_version="1", payload=payload,
                reply_to=reply_to,
            )
        )
        await repo.mark_posted(alert_id, 2000 + alert_id, hit + timedelta(minutes=1))
        await session.commit()


def track_record_names(sent: dict) -> list[str]:
    return [name for name in fields(sent) if name.startswith("Track record")]


async def test_past_hits_of_both_triggers_are_one_list_newest_first(universe):
    await spy_bars(universe)
    await store_popularity(universe, listing("OTHER", polls(date(2026, 3, 3), 1), rank=1, mentions=9))
    await store_polls(universe, reading("SPY", eastern(date(2026, 6, 1), 11), 1.0, 1, 1.0))
    both = date(2026, 11, 12)
    await measured(universe, outcomes(date(2026, 9, 3), 0.01), outcomes(both, 0.02))
    await volume_measured(
        universe, volume_hit(date(2026, 10, 5), 0.03), volume_hit(both, -0.04), volume_hit(date(2026, 9, 4), 0.01)
    )
    await posted(universe, both)
    await posted(universe, date(2026, 9, 3))
    # A Volume surge hit that only replied, on a Popularity Alert the job has yet to measure.
    await posted(universe, LAST)
    async with universe() as session:
        parent = await AlertRepository(session).alert_id_of(LAST, "ABCD")
    await volume_message(universe, LAST, reply_to=parent)

    sent = await report(universe, "ABCD")

    assert totals(sent) == ["P Popularity surge: 3 since March", "V Volume surge: 4 since June"]
    rows = hit_rows(sent)[1:]
    assert len(rows) == 5
    assert [row[:3] for row in rows[:2]] == [["V", "Dec", "18+"], ["P", "Dec", "18*"]]
    assert sorted((row[0], row[2].endswith("*")) for row in rows[2:4]) == [("P", True), ("V", False)]
    assert rows[4][:3] == ["V", "Oct", "5"]
    assert section(sent, "Past hits")[1].split("\n")[-2:] == [
        "* posted as an Alert", "+ posted as a reply",
    ]
    assert row(sent, "Past hits").finding == "3 Popularity surge, 4 Volume surge"
    assert note(sent)[-1] == "**Past hits:** 3 Popularity surge since March, 4 Volume surge since June"


@pytest.mark.parametrize(("kinds", "expected"), [
    ((), []),
    (("volume_only",), ["Track record: Volume surge (volume only)"]),
    (("price_move",), ["Track record: Volume surge (volume with a price move)"]),
    (
        ("price_move", "volume_only"),
        ["Track record: Volume surge (volume only)", "Track record: Volume surge (volume with a price move)"],
    ),
])
async def test_report_shows_the_track_record_of_each_kind_that_has_fired(universe, kinds, expected):
    await spy_bars(universe)
    days = (date(2026, 11, 3), date(2026, 11, 4))
    await volume_measured(
        universe,
        *[volume_hit(day, 0.01, kind=kind) for day, kind in zip(days, kinds, strict=False)],
        volume_hit(date(2026, 11, 5), 0.01, kind="price_move", symbol="NEWC"),
    )

    sent = await report(universe, "ABCD")

    assert track_record_names(sent) == expected
    for name in expected:
        lines = fields(sent)[name].split("\n")
        assert lines[1] == "Rest of that day: median -0.3% vs SPY, 45% beat it (40 cases)"


@pytest.mark.parametrize(("price_move", "label"), [(False, "volume only"), (True, "volume with a price move")])
async def test_an_unmeasured_volume_alert_brings_its_own_kind(universe, price_move, label):
    await spy_bars(universe)
    await volume_message(universe, LAST, price_move=price_move)

    sent = await report(universe, "ABCD")

    assert hit_rows(sent)[1] == ["V", "Dec", "18*", "due", "due", "due"]
    assert track_record_names(sent) == [f"Track record: Volume surge ({label})"]


async def test_a_reply_brings_the_track_record_of_its_own_kind_beside_the_alerts(universe):
    await spy_bars(universe)
    await volume_message(universe, LAST)
    async with universe() as session:
        parent = await AlertRepository(session).alert_id_of(LAST, "ABCD")
    await volume_message(universe, LAST, price_move=True, reply_to=parent, hour=13)

    sent = await report(universe, "ABCD")

    assert track_record_names(sent) == [
        "Track record: Volume surge (volume only)", "Track record: Volume surge (volume with a price move)",
    ]
    # Still one Past hit for the Trigger and day.
    assert hit_rows(sent)[1:] == [["V", "Dec", "18*", "due", "due", "due"]]


async def test_the_report_with_both_triggers_and_every_section_fits_discord_and_a_phone(universe):
    await store_bars(universe, series("ABCD", rising(261, 0.03)), series("SPY", [100.0] * 261))
    before = baseline_polls()
    await store_popularity(universe, listing("ABCD", [*before, NOW], rank=85, mentions=60))
    await store_polls(universe, reading("ABCD", NOW, 1_234.5, 999_999_999, 1_000.0))
    big = [
        contract(far, strike, side, volume=999_999, open_interest=999_999, symbol="ABCD")
        for far, strike in ((date(2028, 1, 21), 1_234.5), (date(2028, 1, 21), 1_240.0))
        for side in ("C", "P")
    ]
    await store_chain(universe, LAST, big)
    await store_morning(universe, big, day=sessions(2, LAST)[0])
    days = sessions(8, date(2026, 11, 30))
    await measured(universe, *[outcomes(day, 0.99, -0.99, 12.5) for day in days], count=99_999)
    await volume_measured(
        universe,
        *[volume_hit(day, 0.99, -0.99, 12.5, kind=("volume_only", "price_move")[n % 2]) for n, day in enumerate(days)],
        count=99_999,
    )
    for day in days:
        await posted(universe, day)

    sent = await report(universe, "ABCD")

    assert [r.label for r in layout_of(sent).rows] == [
        "Popularity", "Price and volume", "Options", "Past hits", "Track record: Popularity surge",
        "Track record: Volume surge (volume only)", "Track record: Volume surge (volume with a price move)",
    ]
    assert_fits(sent)


def assert_fits(sent: dict) -> None:
    """Inside Discord's limits as answered and as shared, and every table fits a phone."""
    view = sent["view"]
    check_message(sent)
    for shown in (layout_of(sent), layout_of(sent).without_images()):
        answered = shown.view(share=discord.ui.Button(label="Share"))
        shared = shown.view(shared_by="Shared by <@9999999999999999999>")
        for posted_as in (answered, shared):
            check_layout(posted_as.to_components(), images=len(shown.images))
    for r in layout_of(sent).rows:
        assert not r.finding.endswith("...") and not r.label.endswith("...")
        for table in r.text.split("```")[1::2]:
            assert max(len(line) for line in table.split("\n")) <= 30
    assert buttons(view) == [("Share", ""), PAPER_TRADE]


async def test_report_ends_with_the_track_record_the_alert_shows(universe):
    await spy_bars(universe)
    await measured(universe, outcomes(date(2026, 11, 3), 0.02))

    sent = await report(universe, "ABCD")

    async with universe() as session:
        records = await latest_track_records(session, POPULARITY_SURGE)
    alert = Alert(symbol="ABCD", trigger=POPULARITY_SURGE, triggered_at=NOW, payload={
        "rule_version": "2", "polled_at": NOW.isoformat(), "fired": ["rank_jump"], "rank": 5, "mentions": 100,
        "rank_24h_ago": 80, "mentions_24h_ago": None, "rank_gain": 75, "mention_ratio": None,
        "mention_multiplier": 5.0, "mention_min_prior": 15,
        "facts": SurgeFacts(
            price_move=FactUnavailable(reason="x"), next_earnings=FactUnavailable(reason="x")
        ).model_dump(mode="json"),
    })
    post = render(PendingAlert(id=1, alert=alert), records)
    assert post.layout is not None
    in_alert = row_texts(post.layout)["Track record"]
    assert list(fields(sent))[-1] == "Track record: Popularity surge"
    assert fields(sent)["Track record: Popularity surge"] == in_alert


async def test_the_report_with_every_section_filled_fits_discord_and_a_phone(universe):
    await store_bars(universe, series("ABCD", rising(261, 0.03)), series("SPY", [100.0] * 261))
    before = baseline_polls()
    await store_popularity(universe, listing("ABCD", [*before, NOW], rank=85, mentions=60))
    # The longest lines an options section has.
    big = [
        contract(far, strike, side, volume=999_999, open_interest=999_999, symbol="ABCD")
        for far, strike in ((date(2028, 1, 21), 1_234.5), (date(2028, 1, 21), 1_240.0))
        for side in ("C", "P")
    ]
    await store_chain(universe, LAST, big)
    await store_morning(universe, big, day=sessions(2, LAST)[0])
    days = sessions(8, date(2026, 11, 30))
    await measured(universe, *[outcomes(day, 0.99, -0.99, 12.5) for day in days])
    for day in days:
        await posted(universe, day)

    sent = await report(universe, "ABCD")

    assert [name.split(" (")[0] for name in fields(sent)] == [
        "Popularity", "Price", "Volume", "Options", "Past hits", "Track record: Popularity surge",
    ]
    assert_fits(sent)


async def test_past_hits_that_cannot_be_read_say_so(universe, monkeypatch, caplog):
    def broken(*args, **kwargs):
        raise RuntimeError("planted")

    monkeypatch.setattr(rs_bot.hits, "past_hits", broken)

    sent = await report(universe, "ABCD")

    assert fields(sent)["Past hits"] == fields(sent)["Track record"] == "This section could not be read."
    assert row(sent, "Past hits").finding == row(sent, "Track record").finding == "Could not be read"
    assert note(sent)[-1] == "**Past hits:** unavailable: could not be read"
    assert "files" in sent
    assert "Past hits section of the Report on ABCD" in caplog.text


@pytest.mark.parametrize("alerted", [True, False])
async def test_spys_past_hits_say_they_are_not_measured(universe, alerted):
    await store_bars(universe, series("SPY", [100.0] * 80))
    await store_popularity(universe, listing("OTHER", polls(date(2026, 3, 3), 1), rank=1, mentions=9))
    await measured(universe, outcomes(date(2026, 11, 3), 0.02))
    if alerted:
        # Of an older rule version than the measured one, so no measurement covers it.
        await posted(universe, date(2026, 11, 12), symbol="SPY", version="1")

    sent = await report(universe, "SPY")

    assert fields(sent)["Past hits"] == "SPY's hits are not measured, because moves are measured against SPY."
    assert ("Track record: Popularity surge" in fields(sent)) is alerted
    assert row(sent, "Past hits").finding == "Not measured for SPY, the benchmark"


async def test_an_alert_of_an_older_rule_version_alone_still_brings_the_track_record(universe):
    await spy_bars(universe)
    await posted(universe, date(2026, 11, 12), version="1")
    await measured(universe, outcomes(date(2026, 11, 3), 0.02, symbol="NEWC"))

    sent = await report(universe, "ABCD")

    assert totals(sent)[0].startswith("P Popularity surge: none")
    assert fields(sent)["Track record: Popularity surge"].startswith("40 cases")


@pytest.mark.parametrize(("module", "broken"), [
    (rs_bot.report, "security_name"), (rs_bot.report, "price_reading"), (rs_bot.hits, "past_hits"),
    (rs_bot.graphs, "draw_candle_graph"), (rs_bot.graphs, "draw_strikes_graph"),
    (rs_bot.graphs, "draw_surges_graph"),
])
async def test_a_part_that_cannot_be_read_or_drawn_is_counted(universe, monkeypatch, module, broken):
    def fail(*args, **kwargs):
        raise RuntimeError("planted")

    monkeypatch.setattr(module, broken, fail)
    counters = new_counters()
    # Something for the rows' graphs to draw.
    await spy_bars(universe)
    await store_chain(universe, LAST, chain_of_the_session())
    await measured(universe, outcomes(date(2026, 11, 12), 0.01))

    await report(universe, "ABCD", counters=counters)

    assert counters["report_part_failures_total"] == 1


async def test_a_share_that_is_rate_limited_is_not_sent_again(universe):
    sent = await report(universe, "ABCD")
    tapped = Interaction()

    async def limited(**kwargs):
        tapped.channel.attempts.append(kwargs)
        raise discord.HTTPException(SimpleNamespace(status=429, reason="Too Many Requests"), "")

    tapped.channel.send = limited

    await tap(sent["view"], tapped)

    assert len(tapped.channel.attempts) == 1
    assert tapped.calls[-1] == ("send", {"content": SHARE_FAILED, "ephemeral": True})


# -- every missing-data reason, as a reader sees it --------------------------------------------


@pytest.mark.parametrize(
    ("unstored", "line"),
    [
        ("ABCD", "5d move n/a: no bar stored for {day}"),
        ("SPY", "5d vs SPY n/a: no SPY bar stored for {day}"),
    ],
)
async def test_a_session_with_no_bar_is_named(universe, unstored, line):
    start = sessions(30)[-6]  # where the 5-day move begins
    bars = series("ABCD", [10.0] * 30) + series("SPY", [100.0] * 30)
    await store_bars(universe, [b for b in bars if (b.symbol, b.session_date) != (unstored, start)])

    price = section(await report(universe, "ABCD"), "Price")[1]

    assert line.format(day=f"{start:%a %b} {start.day}") in price.split("\n")


async def test_a_stock_that_only_ever_moved_with_spy_has_no_multiple(universe):
    await store_bars(universe, series("ABCD", [10.0] * 261), series("SPY", [100.0] * 261))

    price = section(await report(universe, "ABCD"), "Price")[1]

    assert price.split("\n")[2].split() == ["1d", "+0.0%", "+0.0%", "n/a"]
    assert "1d, 5d, 20d x typical n/a: it had no typical move against SPY" in price.split("\n")


async def test_a_suspected_split_in_the_history_alone_takes_only_the_multiple(universe):
    # Halved 160 sessions ago, far outside every move shown.
    closes = [80.0] * 100 + rising(161, 0.03)  # which starts at 40
    await store_bars(universe, series("ABCD", closes, adjusted=False), series("SPY", [100.0] * 261))

    price = section(await report(universe, "ABCD"), "Price")[1]

    assert price.split("\n")[2].split() == ["1d", "+3.0%", "+3.0%", "n/a"]
    assert "1d, 5d, 20d x typical n/a: suspected unadjusted split" in price.split("\n")
    assert "move n/a" not in price


async def test_a_normal_volume_of_no_shares_has_no_multiple(universe):
    await store_bars(
        universe,
        series("ABCD", [10.0] * 30, volumes=[0] * 29 + [1_000]),
        series("SPY", [100.0] * 30),
    )

    sent = await report(universe, "ABCD")

    assert section(sent, "Volume")[1] == "1.0K shares; its normal is no shares at all, so there is no multiple" + NO_POLL


# -- options activity --------------------------------------------------------------------------

SESSION = LAST  # Friday, Dec 18
EVENING = datetime(2026, 12, 18, 23, 10, tzinfo=UTC)
EXPIRY = date(2027, 1, 15)


def contract(
    expiry: date, strike: float, side: str, *, symbol: str = "ABCD", volume: int = 0, open_interest: int = 0,
    bid: float = 1.0, ask: float = 1.1, price: float | None = 25.0, **overrides,
) -> QuotedContract:
    values = {
        "underlying": symbol, "option_symbol": f"{symbol:<6}{expiry:%y%m%d}{side}{int(strike * 1000):08}",
        "expiry": expiry, "strike": strike, "put_call": side, "bid": bid, "ask": ask, "last": 0.0,
        "mark": 0.0, "bid_size": 1, "ask_size": 1, "last_size": 0, "volume": volume,
        "open_interest": open_interest, "quote_time": None, "trade_time": None, "iv": None, "delta": None,
        "gamma": None, "theta": None, "vega": None, "rho": None, "underlying_price": price,
        "multiplier": 100, "expiration_type": "S", "non_standard": False,
    } | overrides
    return QuotedContract(**values)


async def store_chain(
    session_factory, day: date, contracts: list[QuotedContract] | None = None, *, symbol: str = "ABCD",
    status: FetchStatus | None = None, fetched_at: datetime | None = None,
    chain_pass: ChainPass = ChainPass.EVENING,
) -> None:
    contracts = contracts or []
    record = ChainFetchRecord(
        session_date=day, chain_pass=chain_pass, underlying=symbol,
        status=status or (FetchStatus.OK if contracts else FetchStatus.EMPTY), attempts=1,
        contract_count=len(contracts),
        fetched_at=fetched_at or datetime.combine(day, datetime.min.time(), tzinfo=UTC) + timedelta(hours=23),
    )
    async with session_factory() as session:
        repository = ChainRepository(session)
        if chain_pass is ChainPass.EVENING:
            await repository.store(record, contracts)
        else:
            await repository.store_open_interest(record, [OpenInterest.of(c) for c in contracts])
        await session.commit()


def chain_of_the_session() -> list[QuotedContract]:
    return [
        contract(EXPIRY, 25.0, "C", volume=4_200, open_interest=610, bid=0.80, ask=0.90),
        contract(EXPIRY, 25.0, "P", volume=2_000, open_interest=300, bid=0.70, ask=0.75),
        contract(EXPIRY, 30.0, "C", volume=8_200, open_interest=83_000, bid=0.05, ask=0.10),
        contract(EXPIRY, 20.0, "P", volume=1_100, open_interest=40_000, bid=0.05, ask=0.10),
        # Expires within 7 days, so its quotes are not the priced-in move's.
        contract(date(2026, 12, 24), 25.0, "C", volume=0, open_interest=90, bid=9.0, ask=9.1),
    ]


async def store_history(session_factory, totals: list[int | None]) -> None:
    """One evening chain per earlier session; None is a Tombstone."""
    for day, total in zip(sessions(len(totals), date(2026, 12, 17)), totals, strict=True):
        if total is None:
            await store_chain(session_factory, day, status=FetchStatus.FAILED)
        else:
            await store_chain(session_factory, day, [contract(EXPIRY, 25.0, "C", volume=total)] if total else [])


PREVIOUS = date(2026, 12, 17)
# The morning after each session, when its pass has run.
MORNING_AFTER_PREVIOUS = datetime(2026, 12, 18, 12, 30, tzinfo=UTC)
MORNING_AFTER_SESSION = datetime(2026, 12, 21, 12, 30, tzinfo=UTC)


async def store_morning(
    session_factory, contracts: list[QuotedContract] | None = None, *, day: date = PREVIOUS,
    status: FetchStatus | None = None, fetched_at: datetime = MORNING_AFTER_PREVIOUS,
) -> None:
    await store_chain(
        session_factory, day, contracts, status=status, fetched_at=fetched_at, chain_pass=ChainPass.MORNING
    )


def zeroed(contracts: list[QuotedContract]) -> list[QuotedContract]:
    """The evening chain as Schwab answers it after its reset."""
    return [c.model_copy(update={"open_interest": 0}) for c in contracts]


async def options(session_factory, ticker: str = "ABCD", now: datetime = NOW) -> tuple[str, str]:
    return section(await report(session_factory, ticker, now=now), "Options")


async def test_the_options_section_shows_the_latest_evening_chain(universe):
    await spy_bars(universe)
    # The oldest session is past the 60 the normal is taken over.
    await store_history(universe, [10**9] + [5_500] * 60)
    await store_chain(universe, SESSION, zeroed(chain_of_the_session()))
    await store_morning(universe, chain_of_the_session())

    sent = await report(universe, "ABCD")

    names = list(fields(sent))
    assert names[names.index("Options (session of Fri Dec 18)") - 1].startswith("Volume")
    assert fields(sent)["Options (session of Fri Dec 18)"].split("\n") == [
        "Calls 12,400 · Puts 3,100 (80% calls)",
        "15,500 contracts, 2.8x its normal 5,500",
        "Open interest (Thu Dec 17): 83,700 calls, 40,300 puts",
        "Priced-in move: ±6.3% by Fri Jan 15",
        "Most traded (open interest of Thu Dec 17)",
        "Jan 15 $30 call   8,200 (open interest 83,000)",
        "Jan 15 $25 call   4,200 (open interest 610)",
        "Jan 15 $25 put   2,000 (open interest 300)",
    ]


@pytest.mark.parametrize(
    ("totals", "line"),
    [
        ([100] * 19, "300 contracts; too little history to say what's normal"),
        ([100] * 19 + [None] * 30, "300 contracts; too little history to say what's normal"),
        # Tombstones counted as zero would make the normal 0.
        ([100] * 20 + [None] * 30, "300 contracts, 3.0x its normal 100"),
        # An observed empty chain is a session with no contracts traded.
        ([100] * 10 + [0] * 11, "300 contracts; its normal is no contracts at all, so there is no multiple"),
    ],
)
async def test_normal_contracts_come_from_the_observed_sessions_before(universe, totals, line):
    await store_history(universe, totals)
    await store_chain(universe, SESSION, [contract(EXPIRY, 25.0, "C", volume=300)])

    assert (await options(universe))[1].split("\n")[1] == line


async def test_the_settled_open_interest_replaces_the_total_once_the_morning_has_it(universe):
    chain = chain_of_the_session()
    await spy_bars(universe)
    # The stock's own stored chains stop well before: the session named is the market's.
    await store_chain(universe, date(2026, 11, 3), status=FetchStatus.EMPTY)
    await store_chain(universe, SESSION, zeroed(chain))
    await store_morning(universe, chain)
    settled = [c.model_copy(update={"open_interest": 1_000}) for c in chain[:4]]
    listed_overnight = contract(EXPIRY, 35.0, "C", open_interest=0)
    await store_morning(universe, [*settled, listed_overnight], day=SESSION, fetched_at=MORNING_AFTER_SESSION)

    before = (await options(universe, now=MORNING_AFTER_SESSION - timedelta(minutes=1)))[1].split("\n")
    after = (await options(universe))[1].split("\n")

    assert before[2] == "Open interest (Thu Dec 17): 83,700 calls, 40,300 puts"
    assert after[2] == "Open interest (Fri Dec 18): 2,000 calls, 2,000 puts"
    # Each contract is still compared with the session before's.
    assert after[4:6] == ["Most traded (open interest of Thu Dec 17)", "Jan 15 $30 call   8,200 (open interest 83,000)"]


async def test_a_contract_the_morning_did_not_list_is_not_zero(universe):
    listed, new = contract(EXPIRY, 25.0, "C", volume=3), contract(EXPIRY, 30.0, "C", volume=2)
    await spy_bars(universe)
    await store_chain(universe, SESSION, [listed, new])
    await store_morning(universe, [contract(EXPIRY, 25.0, "C", open_interest=0)])

    lines = (await options(universe))[1].split("\n")

    # A settled 0 is an observation and is shown as one.
    assert lines[-2:] == [
        "Jan 15 $25 call   3 (open interest 0)",
        "Jan 15 $30 call   2 (open interest unavailable, not listed that morning)",
    ]


@pytest.mark.parametrize(
    ("status", "fetched_at", "why"),
    [
        (None, None, "no morning pass record for Thu Dec 17"),
        # Run only after the Report's as-of time.
        (FetchStatus.EMPTY, NOW + timedelta(hours=1), "no morning pass record for Thu Dec 17"),
        (FetchStatus.FAILED, MORNING_AFTER_PREVIOUS, "the morning pass for Thu Dec 17 could not fetch it"),
        (FetchStatus.REJECTED, MORNING_AFTER_PREVIOUS, "the morning pass for Thu Dec 17 could not fetch it"),
        (FetchStatus.EMPTY, MORNING_AFTER_PREVIOUS, "the morning pass for Thu Dec 17 found no contracts"),
    ],
    ids=["no record", "not yet", "failed", "rejected", "empty"],
)
async def test_open_interest_with_no_settled_morning_is_unavailable_and_says_why(universe, status, fetched_at, why):
    await spy_bars(universe)
    await store_chain(universe, SESSION, [contract(EXPIRY, 25.0, "C", volume=3, open_interest=9)])
    if status is not None:
        await store_morning(universe, status=status, fetched_at=fetched_at)
    # A failed pass for the chain's own session changes nothing: it has not settled.
    await store_morning(universe, day=SESSION, status=FetchStatus.FAILED, fetched_at=MORNING_AFTER_SESSION)

    lines = (await options(universe))[1].split("\n")

    assert lines[2] == f"Open interest: unavailable, {why}"
    assert lines[4:] == [f"Most traded (open interest unavailable: {why})", "Jan 15 $25 call   3"]


async def test_the_chains_own_total_is_shown_when_only_the_session_before_is_missing(universe):
    chain = chain_of_the_session()
    await spy_bars(universe)
    await store_chain(universe, SESSION, chain)
    await store_morning(universe, chain, day=SESSION, fetched_at=MORNING_AFTER_SESSION)

    lines = (await options(universe))[1].split("\n")

    assert lines[2] == "Open interest (Fri Dec 18): 83,700 calls, 40,300 puts"
    assert lines[4] == "Most traded (open interest unavailable: no morning pass record for Thu Dec 17)"
    assert lines[5] == "Jan 15 $30 call   8,200"


async def test_with_no_spy_bars_the_session_before_is_not_known(universe):
    await store_chain(universe, SESSION, [contract(EXPIRY, 25.0, "C", open_interest=5)])

    lines = (await options(universe))[1].split("\n")

    assert lines[0] == "Calls 0 · Puts 0"
    assert lines[2] == "Open interest: unavailable, the session before is not known"
    assert not any(line.startswith("Most traded") for line in lines)


@pytest.mark.parametrize(
    ("contracts", "line"),
    [
        (
            [contract(EXPIRY, 25.0, "C", bid=0.0), contract(EXPIRY, 25.0, "P")],
            "Priced-in move by Fri Jan 15: n/a, an at-the-money quote is missing",
        ),
        (
            [contract(EXPIRY, 25.0, "C", bid=0.1, ask=1.0), contract(EXPIRY, 25.0, "P", bid=0.1, ask=1.0)],
            "Priced-in move by Fri Jan 15: n/a, the at-the-money quotes are too wide",
        ),
        (
            [contract(date(2026, 12, 24), 25.0, "C"), contract(date(2026, 12, 24), 25.0, "P")],
            "Priced-in move: n/a, no expiry at least 7 days out",
        ),
    ],
)
async def test_a_priced_in_move_that_cannot_be_read_says_why(universe, contracts, line):
    await store_chain(universe, SESSION, contracts)

    assert (await options(universe))[1].split("\n")[3] == line


@pytest.mark.parametrize(
    ("status", "text"),
    [
        (FetchStatus.FAILED, "The options chain could not be fetched."),
        (FetchStatus.REJECTED, "The options chain could not be fetched."),
        (FetchStatus.EMPTY, "The options chain had no contracts."),
    ],
)
async def test_a_latest_chain_with_nothing_in_it_says_so_and_shows_no_zero(universe, status, text):
    # An earlier good chain is not shown in place of the latest session's.
    await store_history(universe, [100])
    await store_chain(universe, SESSION, status=status)

    name, value = await options(universe)

    assert (name, value) == ("Options (session of Fri Dec 18)", text)


async def test_a_stock_with_no_listed_options_says_that(universe):
    await store_universe(universe, {"ABCD": "Example Corp"}, day=date(2026, 12, 19), unoptionable=("ABCD",))
    await store_chain(universe, SESSION, chain_of_the_session())

    assert await options(universe) == ("Options", "No listed options.")


async def test_no_chain_fetched_after_the_as_of_time_is_read(universe):
    await store_history(universe, [100] * 20)
    later = NOW + timedelta(hours=8)
    await store_chain(universe, SESSION, [contract(EXPIRY, 25.0, "C", volume=300)], fetched_at=later)

    before = await options(universe)
    after = await options(universe, now=later)

    assert before[0] == "Options (session of Thu Dec 17)"
    assert after[0] == "Options (session of Fri Dec 18)"
    assert "3.0x its normal 100" in after[1]


async def test_a_session_fetched_after_the_as_of_time_does_not_count_towards_normal(universe):
    await store_history(universe, [100] * 19)
    late = sessions(20, date(2026, 12, 17))[0]
    await store_chain(universe, late, [contract(EXPIRY, 25.0, "C", volume=100)], fetched_at=NOW + timedelta(hours=1))
    await store_chain(universe, SESSION, [contract(EXPIRY, 25.0, "C", volume=300)])

    assert "too little history" in (await options(universe))[1]


@pytest.mark.parametrize(("totals", "line"), [([0, 1] * 10, "600.0x its normal 0.5"), ([99, 100] * 10, "3.0x its normal 99.5")])
async def test_a_normal_of_half_a_contract_is_shown_as_it_is(universe, totals, line):
    await store_history(universe, totals)
    await store_chain(universe, SESSION, [contract(EXPIRY, 25.0, "C", volume=300)])

    assert (await options(universe))[1].split("\n")[1] == f"300 contracts, {line}"


async def test_an_adjusted_contract_is_marked_among_the_most_traded(universe):
    await store_chain(universe, SESSION, [
        contract(EXPIRY, 25.0, "C", volume=3),
        contract(EXPIRY, 25.0, "C", volume=2, non_standard=True, option_symbol="ABCD1 270115C00025000"),
    ])

    assert (await options(universe))[1].split("\n")[-2:] == [
        "Jan 15 $25 call   3",
        "Jan 15 $25 call (adjusted)   2",
    ]


async def test_a_thread_report_has_the_options_section(universe):
    await store_chain(universe, SESSION, chain_of_the_session())

    built = await rs_bot.report.build_report(
        universe, "ABCD", NOW, counters=new_counters(), thread=(1, volume_alert()), calendar=ExchangeCalendar(),
    )

    assert [name.split(" (")[0] for name in sections(built.layout)] == [
        "Popularity", "Price", "Volume", "Options", "Past hits",
    ]


async def test_an_options_section_that_fails_says_so(universe, monkeypatch, caplog):
    await store_chain(universe, SESSION, chain_of_the_session())

    def broken(*args, **kwargs):
        raise RuntimeError("planted")

    monkeypatch.setattr(rs_bot.report, "options_activity", broken)

    assert await options(universe) == ("Options", "This section could not be read.")
    assert "Options section of the Report on ABCD" in caplog.text


# -- the lines on the session under way -----------------------------------------------------

CALENDAR = ExchangeCalendar()
# Made up for the arithmetic; not a measurement of any market.
SYNTHETIC_CURVE = ((0.5, 0.6), (1.0, 1.0))
HALF_DAY = date(2026, 12, 24)  # closes at 13:00 Eastern


def eastern(day: date, hour: int, minute: int = 0) -> datetime:
    """A December time of day in New York."""
    return datetime(day.year, day.month, day.day, hour + 5, minute, tzinfo=UTC)


def clock_time(at: datetime) -> str:
    return f"<t:{int(at.timestamp())}:t>"


def reading(symbol: str, at: datetime, price: float, volume: int, previous_close: float | None) -> IntradayReading:
    return IntradayReading(
        polled_at=at,
        symbol=symbol,
        price=price,
        previous_close=previous_close,
        volume=volume,
        quote_time=at,
        origin=ReadingOrigin.LIVE,
    )


async def store_polls(session_factory, *found: IntradayReading, also: tuple[datetime, ...] = ()) -> None:
    """Readings, each mark's poll record, and the records of the marks in `also`."""
    async with session_factory() as session:
        repository = IntradayRepository(session)
        await repository.insert_readings(found)
        for mark in {*(item.polled_at for item in found), *also}:
            await repository.record_poll(IntradayPoll(polled_at=mark, asked=2, read=2, failed=0, completed_at=mark))
        await session.commit()


async def store_day_history(session_factory, *, end: date = LAST) -> None:
    """A normal full day of 2.0M shares, and SPY."""
    await store_bars(
        session_factory,
        series("ABCD", [20.0] * 30, end=end, volumes=[2_000_000] * 30),
        series("SPY", [600.0] * 30, end=end),
    )


def both(at: datetime, *, volume: int = 7_440_000) -> tuple[IntradayReading, ...]:
    return reading("ABCD", at, 20.14, volume, 20.06), reading("SPY", at, 601.2, 1, 600.0)


async def day_answer(session_factory, now: datetime, ticker: str = "ABCD") -> dict:
    """What `/report` answered at `now`, with the trading calendar in place."""
    command = ReportCommand(session_factory, FixedClock(now), new_counters(), calendar=CALENDAR)
    interaction = Interaction()
    await command.run(interaction, ticker)
    return interaction.calls[1][1]


async def day_report(session_factory, now: datetime, ticker: str = "ABCD") -> dict[str, str]:
    """The Price and Volume fields' `Today` lines of that answer."""
    sent = await day_answer(session_factory, now, ticker)
    return {
        title: line
        for title in ("Price", "Volume")
        for line in section(sent, title)[1].split("\n")
        if line.startswith("Today")
    }


@pytest.fixture
def synthetic_curve(monkeypatch):
    monkeypatch.setattr(rs_bot.report, "VOLUME_CURVE", SYNTHETIC_CURVE)


async def test_mid_session_price_and_volume_each_gain_a_line(universe, synthetic_curve):
    await store_day_history(universe)
    mark = eastern(NOW.date(), 12, 45)  # half the session
    await store_polls(universe, *both(mark))

    sent = await day_answer(universe, mark + timedelta(minutes=5))

    price, volume = section(sent, "Price")[1].split("\n"), section(sent, "Volume")[1].split("\n")
    assert price[-1] == f"Today (Mon Dec 21): $20.14, +0.4% (SPY +0.2%), as of {clock_time(mark)}"
    assert volume == [
        "2.0M shares, 1.0x its normal 2.0M",
        f"Today (Mon Dec 21): 7.4M shares by {clock_time(mark)}, 6.2x its normal 1.2M by then",
    ]
    # The daily table is as it was.
    assert section(sent, "Price")[0] == "Price (closed Fri Dec 18 at $20.00)"
    assert [row.split()[0] for row in price[2:5]] == ["1d", "5d", "20d"]
    assert "Unusual" not in shown(sent)


@pytest.mark.parametrize(
    ("scale", "said"),
    [
        (1.25, "9.3M shares by {at}, 7.8x its normal 1.2M by then"),
        (None, "7.4M shares by {at}; its normal is n/a: its five-minute volume has no scale factor"),
    ],
)
async def test_a_backfilled_reading_is_shown_scaled_or_without_a_multiple(universe, synthetic_curve, scale, said):
    await store_day_history(universe)
    mark = eastern(NOW.date(), 12, 45)
    found = tuple(
        item.model_copy(update={"origin": ReadingOrigin.BACKFILLED, "volume_scale": scale}) for item in both(mark)
    )
    await store_polls(universe, *found)

    lines = await day_report(universe, mark)

    assert lines["Volume"] == f"Today (Mon Dec 21): {said.format(at=clock_time(mark))}"


@pytest.mark.parametrize(
    ("volume", "said"),
    [
        # At $20.00 a normal of 50,000 shares is $1M a day. Half a session in, the small
        # stock's synthetic curve has traded 80% of a day and the shared one 60%.
        (49_000, "7.4M shares by {at}, 189.8x its normal 39.2K by then"),
        (50_000, "7.4M shares by {at}, 248.0x its normal 30.0K by then"),
        (51_000, "7.4M shares by {at}, 243.1x its normal 30.6K by then"),
    ],
)
async def test_a_stock_under_a_million_dollars_a_day_is_shown_against_its_own_curve(
    universe, synthetic_curve, monkeypatch, volume, said
):
    monkeypatch.setattr(rs_bot.report, "SMALL_STOCK_VOLUME_CURVE", ((0.5, 0.8), (1.0, 1.0)))
    await store_bars(
        universe,
        series("ABCD", [20.0] * 30, end=LAST, volumes=[volume] * 30),
        series("SPY", [600.0] * 30, end=LAST),
    )
    mark = eastern(NOW.date(), 12, 45)
    await store_polls(universe, *both(mark))

    lines = await day_report(universe, mark)

    assert lines["Volume"] == f"Today (Mon Dec 21): {said.format(at=clock_time(mark))}"


async def test_without_a_measured_curve_the_volume_line_has_no_multiple(universe, monkeypatch):
    monkeypatch.setattr(rs_bot.report, "VOLUME_CURVE", ())
    await store_day_history(universe)
    mark = eastern(NOW.date(), 12, 45)
    await store_polls(universe, *both(mark))

    lines = await day_report(universe, mark)

    assert lines["Volume"].endswith(f"shares by {clock_time(mark)}; there is no normal for this time of day yet")
    assert "x its normal" not in lines["Volume"]


@pytest.mark.parametrize(
    "now",
    [
        eastern(NOW.date(), 8),  # before the open
        eastern(NOW.date(), 9, 44),  # before the first mark
        eastern(NOW.date(), 9, 50),  # the first poll may still be running
        eastern(date(2026, 12, 20), 12),  # a Sunday
        eastern(date(2026, 12, 22), 1),  # overnight
    ],
)
async def test_there_are_no_lines_outside_a_session_or_before_its_first_reading(universe, now):
    await store_day_history(universe)
    await store_polls(universe, *both(eastern(NOW.date(), 16)))

    assert await day_report(universe, now) == {}


async def test_the_lines_stay_after_the_close_until_the_daily_bar_is_stored(universe, synthetic_curve):
    await store_day_history(universe)
    close = eastern(NOW.date(), 16)
    await store_polls(universe, *both(close, volume=4_000_000))
    stored = eastern(NOW.date(), 18)
    await store_bars(universe, [bar("ABCD", NOW.date(), 20.5, 4_100_000, fetched_at=stored)])

    before = await day_report(universe, eastern(NOW.date(), 17))

    # Hours old, but the market is shut, so it is not labelled so.
    assert before["Volume"].endswith(f"4.0M shares by {clock_time(close)}, 2.0x its normal 2.0M by then")
    assert before["Price"].endswith(f"as of {clock_time(close)}")
    assert await day_report(universe, stored) == {}


async def test_on_a_half_day_the_curve_is_read_at_the_share_of_the_shorter_session(universe, synthetic_curve):
    await store_day_history(universe, end=date(2026, 12, 23))
    await store_universe(universe, {"ABCD": "Example Corp", "SPY": "Index Fund"}, day=date(2026, 12, 23))
    mark = eastern(HALF_DAY, 11, 15)  # half of 9:30 to 13:00
    await store_polls(universe, *both(mark))

    lines = await day_report(universe, mark)

    assert lines["Volume"].endswith("6.2x its normal 1.2M by then")
    after = await day_report(universe, eastern(HALF_DAY, 14))
    assert "over 30 minutes old" not in after["Volume"]


@pytest.mark.parametrize(("minutes", "old"), [(30, False), (31, True)])
async def test_a_reading_over_30_minutes_old_in_market_hours_is_labelled(universe, minutes, old):
    await store_day_history(universe)
    mark = eastern(NOW.date(), 11)
    await store_polls(universe, *both(mark))

    lines = await day_report(universe, mark + timedelta(minutes=minutes))

    assert [("over 30 minutes old" in line) for line in lines.values()] == [old, old]


async def test_the_latest_reading_by_the_as_of_time_is_shown(universe):
    await store_day_history(universe)
    first, later = eastern(NOW.date(), 11), eastern(NOW.date(), 11, 15)
    await store_polls(universe, *both(first, volume=1_000), *both(later, volume=9_000))

    lines = await day_report(universe, later - timedelta(minutes=1))

    assert f"1.0K shares by {clock_time(first)}" in lines["Volume"]


async def test_a_stock_no_poll_read_says_so(universe):
    await store_day_history(universe)
    mark = eastern(NOW.date(), 11)
    await store_polls(universe, reading("SPY", mark, 601.2, 1, 600.0))

    lines = await day_report(universe, mark)

    assert lines == {
        "Price": "Today (Mon Dec 21): no reading, this stock was not read",
        "Volume": "Today (Mon Dec 21): no reading, this stock was not read",
    }


async def test_a_session_with_no_poll_at_all_says_so(universe):
    await store_day_history(universe)

    lines = await day_report(universe, eastern(NOW.date(), 11))

    assert lines["Price"] == "Today (Mon Dec 21): no reading, no poll has run"


async def test_a_missing_spy_reading_short_history_and_a_suspected_split_are_named(universe, synthetic_curve):
    await store_bars(universe, series("NEWC", [10.0, 10.0]), series("SPY", [600.0] * 30))
    mark = eastern(NOW.date(), 11)
    split = reading("NEWC", mark, 5.0, 100, 10.0).model_copy(update={"suspected_split": True})
    await store_polls(universe, split)

    lines = await day_report(universe, mark, "NEWC")

    assert lines == {
        "Price": "Today (Mon Dec 21): $5.00, change n/a: suspected unadjusted split "
        f"(SPY n/a: no SPY reading at that time), as of {clock_time(mark)}",
        "Volume": f"Today (Mon Dec 21): 100 shares by {clock_time(mark)}; its normal is n/a: suspected unadjusted split",
    }


async def test_too_little_history_and_no_previous_close_are_named(universe, synthetic_curve):
    await store_bars(universe, series("NEWC", [10.0, 10.0]), series("SPY", [600.0] * 30))
    mark = eastern(NOW.date(), 11)
    await store_polls(universe, reading("NEWC", mark, 11.0, 100, None), reading("SPY", mark, 601.2, 1, 600.0))

    lines = await day_report(universe, mark, "NEWC")

    assert "change n/a: the reading has no previous close (SPY +0.2%)" in lines["Price"]
    assert lines["Volume"].endswith("; too little history to say what's normal")


async def test_a_reading_without_a_previous_close_has_no_volume_normal(universe, synthetic_curve):
    await store_day_history(universe)
    mark = eastern(NOW.date(), 11)
    await store_polls(universe, reading("ABCD", mark, 20.0, 100, None), reading("SPY", mark, 601.2, 1, 600.0))

    lines = await day_report(universe, mark)

    assert lines["Volume"] == (
        f"Today (Mon Dec 21): 100 shares by {clock_time(mark)}; its normal is n/a: the reading has no previous close"
    )


async def test_a_quote_from_an_earlier_day_carries_its_date(universe):
    await store_day_history(universe)
    mark, quoted = eastern(NOW.date(), 11), eastern(LAST, 16)
    await store_polls(universe, reading("ABCD", mark, 20.0, 0, 20.0).model_copy(update={"quote_time": quoted}))

    lines = await day_report(universe, mark)

    assert lines["Price"].endswith(f"as of {stamp(quoted)}")


async def test_spys_own_line_has_no_benchmark(universe):
    await store_day_history(universe)
    mark = eastern(NOW.date(), 11)
    await store_polls(universe, *both(mark))

    lines = await day_report(universe, mark, "SPY")

    assert lines["Price"] == f"Today (Mon Dec 21): $601.20, +0.2%, as of {clock_time(mark)}"


# -- the panel, the note and the closed rows ----------------------------------------------------


async def calendar_snapshot(session_factory, day: date, report_date: date, *, fetched_at: datetime = FETCHED) -> None:
    listed = StoredEarnings(
        snapshot_date=day, origin=EarningsOrigin.NIGHTLY, ticker="ABCD", report_date=report_date,
        time_of_day=EarningsTime.AFTER_HOURS, fiscal_quarter=None, eps_forecast=None, estimate_count=None,
        eps_actual=None, surprise_pct=None, fetched_at=fetched_at,
    )
    async with session_factory() as session:
        await EarningsSnapshotRepository(session).insert_many([listed])
        await session.commit()


async def stock_of_note(session_factory, *, last_return: float = 0.06, volume: int = 18_400_000) -> None:
    """ABCD with a year of bars, 14 days of 60 mentions and 340 at the latest poll."""
    before = baseline_polls()
    await store_bars(
        session_factory,
        series("ABCD", rising(261, last_return), volumes=[5_900_000] * 260 + [volume]),
        series("SPY", [100.0] * 261),
    )
    await store_popularity(
        session_factory,
        listing("ABCD", before, rank=85, mentions=60),
        listing("OTHER", before, rank=1, mentions=900),
        [snapshot(NOW - timedelta(minutes=30), "ABCD", 12, 340)],
    )


async def test_the_panel_the_note_and_the_closed_rows_state_the_findings(universe):
    await stock_of_note(universe)
    await store_history(universe, [100] * 20)
    await store_chain(universe, SESSION, [contract(EXPIRY, 25.0, "C", volume=150)])
    close = rising(261, 0.06)[-1]

    sent = await report(universe, "ABCD")

    post = layout_of(sent)
    assert post.header == "**ABCD** Report"
    assert post.colour == discord.Colour.light_grey()
    assert post.panel.split("\n") == [
        "**ABCD** · Example Corp",
        f"${close:,.2f} at the close of Fri Dec 18, +6.00% from the previous close",
        "Next earnings unavailable: no earnings calendar is stored",
    ]
    assert note(sent) == [
        "**Volume, mentions and the price move are 2x normal or more; the price is up 6.0% on Fri Dec 18.**",
        f"**Price:** ${close:,.2f}, +6.0% on Fri Dec 18, 4.0x its typical daily move",
        "**Options:** 150 contracts, 1.5x normal, on Fri Dec 18",
        "**Popularity:** 340 mentions, rank #12, 5.7x normal",
        "**Past hits:** no Popularity surge since December, no Volume surge data",
    ]
    assert [(r.label, r.finding) for r in post.rows] == [
        ("Popularity", "#12 with 340 mentions, 5.7x normal"),
        ("Price and volume", "+6.0% on Fri Dec 18, volume 3.1x normal"),
        ("Options", "150 contracts, 1.5x normal"),
        ("Past hits", "No Popularity surge, no Volume surge data"),
    ]
    assert all("\n-# " in r.text for r in post.rows)  # each says how to read it
    assert post.as_of == (
        f"Report as of <t:{int(NOW.timestamp())}:f>",
        f"Popularity as of <t:{int((NOW - timedelta(minutes=30)).timestamp())}:f>",
        "daily bars to Fri Dec 18",
        "options of Fri Dec 18",
    )
    assert post.marker is None


@pytest.mark.parametrize(
    ("last_return", "volume", "conclusion"),
    [
        (-0.01, 5_900_000, "Mentions are 2x normal or more; the price is down 1.0% on Fri Dec 18"),
        (0.01, 11_800_000, "Volume and mentions are 2x normal or more; the price is up 1.0% on Fri Dec 18"),
    ],
)
async def test_the_conclusion_names_each_measure_at_twice_its_normal(universe, last_return, volume, conclusion):
    await stock_of_note(universe, last_return=last_return, volume=volume)

    assert note(await report(universe, "ABCD"))[0] == f"**{conclusion}.**"


async def test_the_conclusion_says_when_no_measure_is_far_from_normal(universe):
    before = baseline_polls()
    await store_bars(universe, series("ABCD", rising(261, 0.01)), series("SPY", [100.0] * 261))
    await store_popularity(universe, listing("ABCD", [*before, NOW], rank=85, mentions=60))
    await store_universe(universe, {"ABCD": "Example Corp"}, day=date(2026, 12, 19), unoptionable=("ABCD",))

    sent = await report(universe, "ABCD")

    assert note(sent)[0] == "**No measure is 2x its normal or more; the price is up 1.0% on Fri Dec 18.**"
    assert note(sent)[2] == "**Options:** No listed options."


async def test_the_conclusion_does_not_claim_what_it_could_not_compare(universe):
    assert note(await report(universe, "ABCD"))[0] == (
        "**Nothing can be compared with its normal; the price change is unavailable.**"
    )
    await store_bars(universe, series("ABCD", rising(261, 0.01)), series("SPY", [100.0] * 261))

    assert note(await report(universe, "ABCD"))[0] == (
        "**No measure that could be compared is 2x its normal or more; the price is up 1.0% on Fri Dec 18.**"
    )


async def test_the_session_under_way_is_the_price_the_report_speaks_of(universe, synthetic_curve):
    await store_bars(
        universe,
        series("ABCD", rising(261, 0.01), volumes=[2_000_000] * 261),
        series("SPY", [600.0] * 261),
    )
    mark = eastern(NOW.date(), 12, 45)
    last = rising(261, 0.01)[-1]
    await store_polls(
        universe, reading("ABCD", mark, last * 1.05, 7_440_000, last), reading("SPY", mark, 600.0, 1, 600.0)
    )

    sent = await day_answer(universe, mark + timedelta(minutes=5))

    assert layout_of(sent).panel.split("\n")[1] == f"${last * 1.05:,.2f}, +5.00% from the previous close"
    assert note(sent)[0] == (
        "**Volume and the price move are 2x normal or more; the price is up 5.0% on Mon Dec 21.**"
    )
    assert note(sent)[1].endswith("+5.0% on Mon Dec 21, 3.4x its typical daily move")
    assert row(sent, "Price and volume").finding == "+5.0% on Mon Dec 21, volume 6.2x normal"
    assert f"price as of <t:{int(mark.timestamp())}:f>" in layout_of(sent).as_of


@pytest.mark.parametrize(
    ("snapshot_day", "report_date", "line"),
    [
        (LAST, date(2027, 2, 4), "Next earnings: Feb 4, 2027 (after the close)"),
        (LAST, date(2026, 12, 1), "Next earnings unavailable: the stored earnings calendar lists none"),
        (date(2026, 12, 15), date(2027, 2, 4), "Next earnings unavailable: the stored earnings calendar is out of date"),
    ],
)
async def test_the_panel_shows_the_next_earnings_or_why_not(universe, snapshot_day, report_date, line):
    await calendar_snapshot(universe, snapshot_day, report_date)

    assert layout_of(await report(universe, "ABCD")).panel.split("\n")[2] == line


async def test_an_earnings_calendar_fetched_after_the_as_of_time_is_not_read(universe):
    await calendar_snapshot(universe, LAST, date(2027, 2, 4), fetched_at=NOW + timedelta(hours=1))

    panel = layout_of(await report(universe, "ABCD")).panel

    assert panel.endswith("Next earnings unavailable: no earnings calendar is stored")


@pytest.mark.parametrize(
    ("broken", "label", "kept"),
    [
        ("latest_popularity", "Popularity", "**Popularity:** unavailable: could not be read"),
        ("price_reading", "Price and volume", "**Price:** unavailable: could not be read"),
        ("volume_reading", "Price and volume", None),
        ("optionable", "Options", "**Options:** unavailable: could not be read"),
    ],
)
async def test_a_section_that_cannot_be_read_keeps_its_row(universe, monkeypatch, broken, label, kept):
    await stock_of_note(universe)

    def fail(*args, **kwargs):
        raise RuntimeError("planted")

    monkeypatch.setattr(rs_bot.report, broken, fail)

    sent = await report(universe, "ABCD")

    assert [r.label for r in layout_of(sent).rows] == ["Popularity", "Price and volume", "Options", "Past hits"]
    assert "could not be read" in row(sent, label).text.lower()
    if kept:
        assert kept in note(sent)
    if broken == "volume_reading":
        assert row(sent, label).finding == "+6.0% on Fri Dec 18, volume could not be read"
    if broken == "price_reading":
        assert row(sent, label).finding == "Price could not be read, volume 3.1x normal"


def _how_lines_dropped(limited: Layout, untrimmed: Layout) -> int:
    """How many rows of `limited` lack their how-to-read line, having checked that nothing else
    differs from `untrimmed`, that the last rows gave theirs up first and that no more did than
    the limits need."""
    assert (limited.header, limited.panel, limited.note) == (untrimmed.header, untrimmed.panel, untrimmed.note)
    dropped = []
    for index, (got, full) in enumerate(zip(limited.rows, untrimmed.rows, strict=True)):
        assert (got.label, got.finding) == (full.label, full.finding)
        if got.text != full.text:
            text, _, how = full.text.rpartition("\n")
            assert got.text == text and how.startswith("-# ")
            dropped.append(index)
    assert dropped == list(range(len(limited.rows) - len(dropped), len(limited.rows)))
    if dropped:
        rows = list(limited.rows)
        rows[dropped[0]] = untrimmed.rows[dropped[0]]
        with pytest.raises(OverLimit):
            check_finished(replace(limited, rows=tuple(rows)))
    return len(dropped)


@pytest.mark.parametrize("broken", [False, True], ids=["drawing", "graphs failing"])
@pytest.mark.parametrize("spread", [None, SPREAD], ids=["not measured", "measured"])
@pytest.mark.parametrize("unlisted", [False, True], ids=["surges listed", "surges older than those listed"])
@pytest.mark.parametrize(
    ("stale", "gone"),
    [(False, False), (True, False), (False, True), (True, True)],
    ids=["current", "stale reading", "no longer listed", "stale and no longer listed"],
)
async def test_the_longest_report_fits_one_post(
    universe, synthetic_curve, monkeypatch, spread, broken, unlisted, stale, gone
):
    """Every section at its longest, both Triggers, every kind of Track record and every graph:
    drawn or failing here, and refused in `assert_fits`, each answered and shared."""
    await store_bars(universe, series("ABCD", rising(261, 0.03)), series("SPY", [100.0] * 261))
    await store_universe(universe, {"ABCD": "A" * 200, "SPY": "Index Fund"})
    before = baseline_polls()
    await store_popularity(
        universe,
        listing("ABCD", before if gone else [*before, NOW], rank=85, mentions=99_999),
        listing("OTHER", [NOW], rank=1, mentions=9),
    )
    await store_polls(universe, reading("ABCD", NOW, 1_234.5, 999_999_999, 1_000.0), reading("SPY", NOW, 1.0, 1, 1.0))
    asked = NOW + timedelta(minutes=45) if stale else NOW
    big = [
        contract(far, strike, side, volume=999_999, open_interest=999_999, symbol="ABCD", non_standard=True,
                 option_symbol=f"ABCD{side}{strike}")
        for far, strike in ((date(2028, 1, 21), 1_234.5), (date(2028, 1, 21), 1_240.0))
        for side in ("C", "P")
    ]
    await store_history(universe, [100] * 20)
    await store_chain(universe, LAST, big)
    days = sessions(8, date(2026, 11, 30))
    # Popularity surges older than the hits the row lists leave it a line in place of its graph.
    surge_days = sessions(8, date(2026, 10, 30)) if unlisted else days
    await measured(universe, *[outcomes(day, 0.99, -0.99, 12.5) for day in surge_days], count=99_999,
                   no_move_size=999, unpriced=999, case_sizes=spread, ordinary_sizes=spread)
    await volume_measured(
        universe,
        *[volume_hit(day, 0.99, -0.99, 12.5, kind=("volume_only", "price_move")[n % 2]) for n, day in enumerate(days)],
        count=99_999, case_sizes=spread, ordinary_sizes=spread,
    )
    for day in surge_days:
        await posted(universe, day)
    # Replies among the hits listed add the table's second footnote.
    async with universe() as session:
        first = (await session.execute(select(func.min(AlertRow.id)))).scalar_one()
    for day in days[-3:]:
        await volume_message(universe, day, reply_to=first)

    def fail(*args):
        raise RuntimeError("planted graph fault")

    if broken:
        for name in (
            "draw_candle_graph", "draw_recent_graph", "draw_change_graph", "draw_strikes_graph", "draw_surges_graph",
            "draw_sizes_graph",
        ):
            monkeypatch.setattr(rs_bot.graphs, name, fail)

    # Each Report as it stood before any how-to-read line was dropped.
    untrimmed: list[Layout] = []
    fitted = rs_bot.render._fitted
    monkeypatch.setattr(rs_bot.render, "_fitted", lambda layout: fitted(untrimmed.append(layout) or layout))

    sent = await report(universe, "ABCD", asked)

    assert ("over 30 minutes old" in row(sent, "Price and volume").text) is stale
    assert ("Not listed at the latest poll." in fields(sent)["Popularity"]) is gone
    (before_fitting,) = untrimmed
    dropped = _how_lines_dropped(layout_of(sent), before_fitting)
    if not (stale or gone):
        assert dropped == 0
    assert len(layout_of(sent).rows) == 7
    sizes = [f"sizes-{kind}.png" for kind in ("popularity_surge", "volume_surge-volume_only", "volume_surge-price_move")]
    past_hits = [] if unlisted else ["past-hits.png"]
    images = ["report.png", "recent.png", "change.png", "options.png", *past_hits, *(sizes if spread else [])]
    assert [image.filename for image in layout_of(sent).images] == ([] if broken else images)
    # Every graph of the post is there, drawn or as the line saying why not.
    missing = [ROW_GRAPH_FAILED] * 3 + ([NO_SURGE_LISTED] if unlisted else [ROW_GRAPH_FAILED])
    if broken:
        assert layout_of(sent).graph == GRAPH_FAILED
        assert [r.graph for r in layout_of(sent).rows] == missing + [ROW_GRAPH_FAILED if spread else SIZES_NOT_MEASURED] * 3
    else:
        assert all(r.graph is not None for r in layout_of(sent).rows)
    assert_fits(sent)
    # Too long in full, so the Track record rows are shorter; each still explains its own figures.
    how = "-# vs SPY, x typical: medians. 2x+: share at 2x typical; ordinary: usual."
    records = [r.text.split("\n") for r in before_fitting.rows if r.label.startswith("Track record")]
    assert len(records) == 3
    for lines in records:
        assert lines[-1] == how
        assert lines[0] == "99999 cases, 2 live"
        # The counts of the two rows the table gives up, with what each means.
        assert not [line for line in lines if line.startswith(("no size", "unpriced"))]
    assert [lines[-2] for lines in records] == [
        "1d/5d/20d: no size 999/999/999 (move unknown); unpriced 999/999/999 (no bar)",
        *["1d/5d/20d: no size 1/1/1 (move unknown); unpriced 1/1/1 (no bar)"] * 2,
    ]


async def test_a_thread_report_over_the_limit_drops_its_last_how_to_read_line(universe, monkeypatch):
    async def built() -> Layout:
        post = await rs_bot.report.build_report(
            universe, "ABCD", NOW, counters=new_counters(), thread=(1, volume_alert()), calendar=ExchangeCalendar(),
        )
        return post.layout

    def takes(limit: int) -> bool:
        monkeypatch.setattr(rs_bot.layout, "MAX_CHARACTERS", limit)
        try:
            check_finished(fits)
        except OverLimit:
            return False
        return True

    fits = await built()
    assert all("\n-# " in r.text for r in fits.rows)
    # One character fewer than the post needs.
    needs = bisect.bisect_left(range(4_000), True, key=takes)
    monkeypatch.setattr(rs_bot.layout, "MAX_CHARACTERS", needs - 1)

    assert _how_lines_dropped(await built(), fits) == 1


@pytest.mark.parametrize(
    ("alert", "colour"),
    [(volume_alert(), discord.Colour(0xD28E05)), (volume_alert().model_copy(update={"trigger": "popularity_surge"}), discord.Colour.blue())],
)
async def test_a_thread_reports_panel_is_its_triggers_colour(universe, alert, colour):
    built = await rs_bot.report.build_report(
        universe, "ABCD", NOW, counters=new_counters(), thread=(1, alert), calendar=ExchangeCalendar(),
    )

    assert built.layout.colour == colour


# -- the rows' graphs --------------------------------------------------------------------------


def drawn(monkeypatch, name: str) -> list:
    """What each call of the drawing `name` was given, after the symbol."""
    calls = []
    draw = getattr(rs_bot.graphs, name)

    def keep(symbol, *args):
        calls.append(args)
        return draw(symbol, *args)

    monkeypatch.setattr(rs_bot.graphs, name, keep)
    return calls


async def test_the_options_row_shows_its_evening_chain_by_strike(universe, monkeypatch):
    await store_chain(universe, sessions(2, LAST)[0], [contract(EXPIRY, 99.0, "C", volume=7)])
    await store_chain(universe, SESSION, chain_of_the_session())
    calls = drawn(monkeypatch, "draw_strikes_graph")

    sent = await report(universe, "ABCD")

    ((session, graph),) = calls
    assert session == SESSION
    assert [(s.strike, s.calls, s.puts) for s in graph.strikes] == [(20.0, 0, 1_100), (25.0, 4_200, 2_000),
                                                                   (30.0, 8_200, 0)]
    assert graph.price == 25.0
    picture = row(sent, "Options").graph
    assert isinstance(picture, PostImage) and picture.data.startswith(b"\x89PNG")
    assert picture.description.startswith("ABCD contracts traded by strike, session of Fri Dec 18")
    assert "Most calls: 8,200 at $30.00. Most puts: 2,000 at $25.00. Stock price: $25.00." in picture.description
    assert_fits(sent)


def test_the_strikes_figure_puts_calls_above_the_line_puts_below_and_marks_the_price():
    graph = StrikesGraph((StrikeVolume(20.0, 0, 1_100), StrikeVolume(25.0, 4_200, 2_000)), price=26.0, outside=12)

    (panel,) = rs_bot.chart.strikes_figure("ABCD", SESSION, graph).axes

    assert panel.get_title(loc="left") == "ABCD contracts by strike, Fri Dec 18"
    assert [bar.get_height() for bar in panel.patches] == [0, 4_200, -1_100, -2_000]
    assert [line.get_xdata()[0] for line in panel.lines if line.get_linestyle() == "--"] == [26.0]
    said = [text.get_text() for text in panel.texts]
    assert said == ["Calls (up)", "Puts (down)\n12 at other strikes not shown", "price $26.00"]


@pytest.mark.parametrize(
    ("status", "contracts", "reason"),
    [
        (FetchStatus.FAILED, [], None),
        (FetchStatus.EMPTY, [], None),
        (None, [], None),
        (None, [contract(EXPIRY, 25.0, "C")], "No graph: no contract traded."),
    ],
)
async def test_an_options_row_with_nothing_to_draw_has_no_graph(universe, status, contracts, reason):
    if status is not None or contracts:
        await store_chain(universe, SESSION, contracts, status=status)

    assert row(await report(universe, "ABCD"), "Options").graph == reason


async def test_past_hits_draw_the_popularity_surges_the_row_lists(universe, monkeypatch):
    await spy_bars(universe)
    days = [date(2026, 10, 1), date(2026, 10, 5), date(2026, 11, 12)]
    await measured(universe, *[outcomes(day, 0.01, 0.02, 0.03) for day in days])
    await volume_message(universe, date(2026, 12, 1))
    await posted(universe, date(2026, 12, 17))  # its later returns are due
    await store_popularity(
        universe,
        listing("ABCD", [at for back in range(14, 0, -1) for at in polls(date(2026, 12, 17) - timedelta(back), 4)],
                rank=85, mentions=60),
        listing("ABCD", polls(date(2026, 12, 17), 1), rank=2, mentions=300),
    )
    calls = drawn(monkeypatch, "draw_surges_graph")

    sent = await report(universe, "ABCD")

    ((cases, as_of),) = calls
    assert as_of == NOW.date()
    listed = [date(*(2026, month, day)) for month, day in ((12, 17), (11, 12), (10, 5), (10, 1))]
    assert [case.hit.day for case in cases] == listed  # not the Volume surge's
    newest = cases[0]
    assert newest.normal == 60
    assert newest.multiples[AROUND_DAYS - 1 : AROUND_DAYS + 2] == (1.0, 5.0, None)
    assert newest.hit.moves[1:] == (NoMove.DUE, NoMove.DUE)
    assert cases[1].normal is None and set(cases[1].multiples) == {None}
    picture = row(sent, "Past hits").graph
    assert isinstance(picture, PostImage) and picture.data.startswith(b"\x89PNG")
    assert "past hits of Popularity surge only" in picture.description
    assert "Dec 17: 5.0x normal on the day; 1d n/a, 5d due, 20d due." in picture.description
    assert "Nov 12: no normal to compare mentions with; 1d +1.0%, 5d +2.0%, 20d +3.0%." in picture.description
    assert_fits(sent)


def test_the_surges_figure_leaves_a_return_that_is_not_known_undrawn():
    def case(day: date, moves: tuple, multiples: tuple, normal: int | None = 60) -> SurgeCase:
        hit = PastHit(POPULARITY_SURGE, day, NOW, "", True, False, moves)
        return SurgeCase(hit, normal, multiples)

    around = [None] * AROUND_DAYS
    newest = case(date(2026, 12, 17), (0.01, NoMove.DUE, NoMove.NOT_AVAILABLE), (*around, 5.0, *around))
    older = case(date(2025, 11, 3), (-0.02, -0.04, -0.06), (*around, None, *around), normal=None)

    figure = rs_bot.chart.surges_figure("ABCD", (newest, older), NOW.date())

    mentions, after = figure.axes
    assert mentions.get_title(loc="left") == "ABCD Popularity surges only"
    assert [text.get_text() for text in figure.legends[0].get_texts()] == ["Dec 17", "Nov 3 2025"]
    first, second = after.lines[:2]
    assert first.get_ydata()[0] == 0.01 and all(math.isnan(value) for value in first.get_ydata()[1:])
    assert list(second.get_ydata()) == [-0.02, -0.04, -0.06]
    assert first.get_marker() != second.get_marker()
    assert "due or n/a: not drawn" in [text.get_text() for text in after.texts]
    assert "1.0" not in [text.get_text() for text in mentions.texts]
    assert "5.0x Dec 17" in [text.get_text() for text in mentions.texts]
    assert any("no normal: Nov 3 2025" in text.get_text() for text in mentions.texts)


async def test_a_stock_with_no_past_popularity_surge_says_why_its_past_hits_have_no_graph(universe):
    await spy_bars(universe)
    assert row(await report(universe, "ABCD"), "Past hits").graph == "No graph: no past Popularity hit."

    await volume_message(universe, LAST)

    assert row(await report(universe, "ABCD"), "Past hits").graph == "No graph: no past Popularity hit."


async def test_popularity_surges_older_than_the_hits_listed_are_not_drawn(universe):
    await spy_bars(universe)
    await posted(universe, date(2026, 11, 2))
    for day in sessions(5):
        await volume_message(universe, day)

    sent = await report(universe, "ABCD")

    assert row(sent, "Past hits").graph == "No graph: no listed Popularity surge."


async def test_past_hits_with_nothing_yet_to_draw_have_no_graph(universe):
    await spy_bars(universe)
    await posted(universe, LAST)

    sent = await report(universe, "ABCD")

    assert row(sent, "Past hits").graph == "No graph: nothing to draw for past hits."


async def test_a_thread_reports_graph_of_past_hits_leaves_its_own_alerts_hit_out(universe, monkeypatch):
    await spy_bars(universe)
    await measured(universe, outcomes(date(2026, 11, 3), 0.01, 0.02, 0.03))
    await posted(universe, NOW.date())
    calls = drawn(monkeypatch, "draw_surges_graph")

    await rs_bot.report.build_report(
        universe, "ABCD", NOW + timedelta(hours=1), counters=new_counters(), thread=(1, volume_alert()),
        calendar=ExchangeCalendar(),
    )

    ((cases, _),) = calls
    assert [case.hit.day for case in cases] == [date(2026, 11, 3)]


def test_the_surges_figure_tells_a_normal_of_no_mentions_from_one_not_known():
    none = (None,) * (2 * AROUND_DAYS + 1)
    cases = tuple(
        SurgeCase(PastHit(POPULARITY_SURGE, day, NOW, "", True, False, (0.01, 0.02, 0.03)), normal, none)
        for day, normal in ((date(2026, 12, 17), 0), (date(2026, 11, 3), None))
    )

    mentions, _ = rs_bot.chart.surges_figure("ABCD", cases, NOW.date()).axes

    assert [text.get_text() for text in mentions.texts] == [
        "No multiple to draw\nno normal: Nov 3\nnot normally discussed: Dec 17"
    ]


# -- the Track record rows' graphs ----------------------------------------------------------------


async def every_kind_measured(session_factory, **figures) -> None:
    days = sessions(8, date(2026, 11, 30))
    await measured(session_factory, *[outcomes(day, 0.99, -0.99, 12.5) for day in days], **figures)
    await volume_measured(
        session_factory,
        *[volume_hit(day, 0.99, -0.99, 12.5, kind=("volume_only", "price_move")[n % 2]) for n, day in enumerate(days)],
        **figures,
    )
    for day in days:
        await posted(session_factory, day)


def record_rows(sent: dict) -> list[Row]:
    return [r for r in layout_of(sent).rows if r.label.startswith("Track record")]


async def test_each_track_record_row_of_a_report_has_its_own_graph(universe):
    await spy_bars(universe)
    await every_kind_measured(universe, case_sizes=SPREAD, ordinary_sizes=SPREAD)

    sent = await report(universe, "ABCD")

    assert [r.graph.filename for r in record_rows(sent)] == [
        "sizes-popularity_surge.png", "sizes-volume_surge-volume_only.png", "sizes-volume_surge-price_move.png",
    ]
    assert_fits(sent)


async def test_a_report_row_not_yet_measured_says_so(universe):
    await spy_bars(universe)
    await every_kind_measured(universe)

    sent = await report(universe, "ABCD")

    assert [r.graph for r in record_rows(sent)] == [SIZES_NOT_MEASURED] * 3
