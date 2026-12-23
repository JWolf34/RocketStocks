"""`/report`, from a typed ticker to the message sent.

The database is real, the clock fixed and every row synthetic; the interaction is a
stand-in that records what Discord would be told.
"""

import asyncio
import logging
import math
import threading
from datetime import UTC, date, datetime, timedelta
from types import SimpleNamespace

import discord
import pytest
from discord import app_commands
from matplotlib.dates import num2date
from sqlalchemy import select

import rs_bot.chart
import rs_bot.render
import rs_bot.report
from rs_analysis.popularity import CHART_DAYS
from rs_bot.commands import register_commands
from rs_bot.counters import new_counters
from rs_bot.pings import PingRoles
from rs_bot.render import Report, render
from rs_bot.report_command import FAILED, NO_UNIVERSE, NOT_TRACKED, ReportCommand
from rs_bot.report_share import SHARE_FAILED, ReportUses, ShareView
from rs_bot.schwab_auth import SchwabAuthFlow
from rs_bot.testing import FixedClock
from rs_domain import (
    POPULARITY_SURGE,
    Alert,
    ChainFetchRecord,
    ChainPass,
    FactUnavailable,
    FetchStatus,
    OpenInterest,
    OptionContract,
    Outcome,
    PopularityOrigin,
    PopularitySnapshot,
    StoredDailyBar,
    SurgeFacts,
    TrackRecord,
    UniverseCounts,
    UniverseListing,
    UniverseSnapshot,
    eastern_day_start,
)
from rs_persistence import (
    AlertRepository,
    ChainRepository,
    DailyBarRepository,
    PendingAlert,
    PopularityRepository,
    ReportUseRepository,
    ReportUseRow,
    TrackRecordRepository,
    UniverseRepository,
)
from rs_query import latest_track_records

NOW = datetime(2026, 12, 21, 15, 0, tzinfo=UTC)  # Monday, 10:00 Eastern
LAST = date(2026, 12, 18)  # the Friday before
FETCHED = datetime(2026, 12, 18, 23, 0, tzinfo=UTC)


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
        await asyncio.sleep(0)  # so a second tap can arrive while the first is posting
        if self.fails:
            raise discord.DiscordServerError(SimpleNamespace(status=502, reason="Bad Gateway"), "")
        if self.refuses or (self.refuses_files and "file" in kwargs):
            raise missing_permissions()
        self.posts.append(kwargs)


async def report(
    session_factory, ticker: str, now: datetime = NOW, counters: dict[str, int] | None = None
) -> dict:
    """What `/report ticker` answered, having checked that only the caller sees it."""
    interaction = Interaction()
    command = ReportCommand(session_factory, FixedClock(now), new_counters() if counters is None else counters)
    await command.run(interaction, ticker)
    (first, deferred), (second, sent) = interaction.calls
    assert (first, deferred) == ("defer", {"ephemeral": True, "thinking": True})
    assert second == "send" and sent["ephemeral"] is True
    return sent


def fields(sent: dict) -> dict[str, str]:
    return {f.name: f.value for f in sent["embed"].fields}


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

    assert sent["embed"].title == "ABCD · Example Corp"
    assert [f.name for f in sent["embed"].fields] == [
        "Popularity",
        f"Price (closed Fri Dec 18 at ${closes[-1]:,.2f})",
        "Volume (Fri Dec 18)",
        "Options",
        "Past surges",
    ]
    price = section(sent, "Price")[1]
    table = price.split("\n")
    assert table[0] == table[-1] == "```"
    assert table[1].split() == ["move", "vs", "SPY", "x", "typical"]
    assert table[2].split() == ["1d", "+3.0%", "+2.0%", "1.3x"]
    assert [row.split()[0] for row in table[3:5]] == ["5d", "20d"]
    assert max(len(row) for row in table) <= 32  # a phone's code block
    assert section(sent, "Volume")[1] == "18.4M shares, 3.1x its normal 5.9M"
    text = str(sent["embed"].to_dict())
    assert "Unusual" not in text
    assert sent["file"].fp.read().startswith(b"\x89PNG") and sent["embed"].image.url is None


@pytest.mark.parametrize("typed", ["brk.b", " $BRK.B ", "BRK/B", "brk-b", "$brk/b"])
async def test_the_ticker_is_normalised(universe, typed):
    sent = await report(universe, typed)
    assert sent["embed"].title == "BRK.B · Sample Holdings"


async def test_no_stored_universe_is_said_as_that(session_factory):
    assert (await report(session_factory, "ABCD"))["content"] == NO_UNIVERSE


async def test_a_stock_outside_the_latest_universe_is_not_tracked(universe):
    await store_universe(universe, {"GONE": "Left Since"}, day=date(2026, 12, 17))

    for ticker in ("ZZZZ", "GONE"):
        sent = await report(universe, ticker)
        assert (sent["content"], "embed" in sent) == (NOT_TRACKED, False)


async def test_a_stock_with_nothing_stored_says_so_in_every_section(universe):
    sent = await report(universe, "ABCD")
    assert fields(sent) == {
        "Popularity": "No Popularity is stored for this stock.",
        "Price": "No daily bars are stored for this stock.",
        "Volume": "No daily bars are stored for this stock.",
        "Options": "No options chain is stored for this stock.",
        "Past surges": "No past surge is stored.",
    }


async def test_too_little_history_is_named_for_each_number(universe):
    await store_bars(universe, series("NEWC", [10.0, 11.0]), series("SPY", [100.0] * 30))

    sent = await report(universe, "NEWC")

    price = section(sent, "Price")[1]
    assert price.split("\n")[2].split() == ["1d", "+10.0%", "+10.0%", "n/a"]
    assert price.split("\n")[3].split() == ["5d", "n/a", "n/a", "n/a"]
    assert "1d x typical n/a: under 120 earlier sessions to say what is typical" in price
    assert "5d, 20d move n/a: too few sessions stored" in price
    assert section(sent, "Volume")[1] == "5.9M shares; too little history to say what's normal"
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
    assert section(sent, "Volume")[1] == "5.9M shares; its normal is n/a: suspected unadjusted split"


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

    built = await rs_bot.report.build_report(universe, "ABCD", NOW, counters=new_counters())
    after = await report(universe, "ABCD", now=evening)

    assert built.embed.title == "ABCD · Example Corp"
    assert built.embed.fields[1].name == "Price (closed Fri Dec 18 at $10.00)"
    assert "behind" not in built.embed.fields[1].value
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
        await ReportCommand(universe, FixedClock(NOW), new_counters()).suggest("abcd")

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
    command = ReportCommand(session_factory, FixedClock(NOW), new_counters())

    found = await command.suggest("cat")

    assert [c.value for c in found] == ["CAT", "CATO", "BOB", "DOG"]
    assert found[0].name == "CAT · Caterpillar"
    assert [c.value for c in await command.suggest("$brk/")] == ["BRK.B"]
    assert [c.value for c in await command.suggest("_plot")] == ["DOG"]
    assert await command.suggest("%") == []


async def test_suggestions_stop_at_25_and_come_from_the_latest_universe(session_factory):
    await store_universe(session_factory, {"AOLD": "Gone"}, day=date(2026, 12, 17))
    await store_universe(session_factory, {f"A{n:02}": "N" * 200 for n in range(30)})

    found = await ReportCommand(session_factory, FixedClock(NOW), new_counters()).suggest("a")

    assert [c.value for c in found] == [f"A{n:02}" for n in range(25)]
    assert max(len(c.name) for c in found) == 100


async def test_report_is_for_every_member_in_the_server_only(universe):
    tree = app_commands.CommandTree(discord.Client(intents=discord.Intents.default()))
    register_commands(
        tree,
        flow=SchwabAuthFlow(universe),
        pings=PingRoles(universe),
        reports=ReportCommand(universe, FixedClock(NOW), new_counters()),
        admin_user_id=None,
    )
    command = tree.get_command("report")
    interaction = Interaction()

    await command.callback(interaction, ticker="BRK.B")

    assert command.guild_only and command.default_permissions is None
    assert command.parameters[0].autocomplete
    assert interaction.calls[1][1]["embed"].title == "BRK.B · Sample Holdings"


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

    assert sent["embed"].fields[0].name == "Popularity"
    assert sent["embed"].fields[0].value.split("\n") == [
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
    original = rs_bot.chart.chart_figure

    def keep(symbol, data):
        assert threading.current_thread() is not threading.main_thread()
        drawn.append(original(symbol, data))
        return drawn[-1]

    monkeypatch.setattr(rs_bot.chart, "chart_figure", keep)
    return drawn


async def test_the_chart_draws_three_months_of_mentions_above_the_closes(universe, figures):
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
    await store_bars(
        universe,
        series("ABCD", [10.0, 11.0], end=date(2026, 12, 17)),
        series("SPY", [100.0] * 100),
    )

    sent = await report(universe, "ABCD")

    [figure] = figures
    mentions, price = figure.axes
    assert mentions.get_shared_x_axes().joined(mentions, price)
    assert mentions.get_position().y0 > price.get_position().y1
    assert mentions.get_title(loc="left") == "ABCD mentions per day (hatched: no data)"
    days = [today - timedelta(days=n) for n in range(CHART_DAYS)][::-1]
    bars = {num2date(bar.get_center()[0]).date(): bar.get_height() for bar in mentions.containers[0]}
    assert bars == {date(2026, 12, 17): 80, date(2026, 12, 18): 0, today: 70}
    hatched = {num2date(p.get_x() + p.get_width() / 2).date() for p in mentions.patches if p.get_hatch()}
    assert hatched == set(days) - set(bars)

    [line] = price.lines
    closes = dict(zip((num2date(x).date() for x in line.get_xdata()), line.get_ydata(), strict=True))
    assert min(closes) >= days[0] and max(closes) == LAST
    assert (closes[date(2026, 12, 16)], closes[date(2026, 12, 17)]) == (10.0, 11.0)
    assert math.isnan(closes[LAST])  # SPY traded and the stock has no bar

    image = sent["file"].fp.read()
    assert image.startswith(b"\x89PNG")
    assert sent["embed"].description is None


async def test_a_chart_that_cannot_be_drawn_leaves_the_text(universe, monkeypatch, caplog):
    def broken(*args):
        raise RuntimeError("planted")

    monkeypatch.setattr(rs_bot.render, "draw_chart", broken)

    sent = await report(universe, "ABCD")

    assert "file" not in sent
    assert sent["embed"].description == "The chart is unavailable."
    assert list(fields(sent)) == ["Popularity", "Price", "Volume", "Options", "Past surges"]
    assert "chart of the Report on ABCD" in caplog.text


def test_a_report_with_an_image_sends_it_as_a_fresh_file_each_time():
    finished = Report(discord.Embed(title="ABCD"), image=b"png bytes")

    first, second = finished.message(), finished.message()

    assert first["embed"] is finished.embed
    assert first["file"] is not second["file"]
    assert first["file"].fp.read() == second["file"].fp.read() == b"png bytes"
    assert Report(discord.Embed()).message().keys() == {"embed"}


async def uses(session_factory) -> list[tuple[int, datetime, bool]]:
    async with session_factory() as session:
        rows = await session.scalars(select(ReportUseRow).order_by(ReportUseRow.id))
        return [(r.discord_user_id, r.used_at, r.shared) for r in rows]


async def tap(view: ShareView, interaction: Interaction) -> None:
    (button,) = view.children
    assert button.label == "Share"
    await button.callback(interaction)


async def test_share_posts_the_same_report_where_the_command_was_run(universe, figures):
    await store_bars(universe, series("ABCD", [10.0] * 30), series("SPY", [100.0] * 30))
    sent = await report(universe, "ABCD")
    image = sent["file"].fp.read()
    sent["file"].close()  # as sending it does
    await store_bars(universe, [bar("ABCD", NOW.date(), 99.0, 1)])  # a rebuild would show this
    thread = Channel()
    tapped = Interaction(channel=thread)

    await tap(sent["view"], tapped)

    (post,) = thread.posts
    assert post["embed"] is sent["embed"]
    assert image.startswith(b"\x89PNG") and post["file"].fp.read() == image
    assert len(figures) == 1  # the chart is not drawn again
    assert await uses(universe) == [(7, NOW, True)]
    assert post["content"] == "Shared by <@7>"
    assert post["silent"] is True
    mentions = post["allowed_mentions"]
    assert (mentions.everyone, mentions.users, mentions.roles, mentions.replied_user) == (False,) * 4
    assert tapped.calls == [("edit", {"view": None})]
    assert sent["view"].is_finished()


async def test_share_posts_the_same_image(universe):
    finished = Report(discord.Embed(title="ABCD"), image=b"png bytes")
    view = ShareView(finished, ReportUses(universe))
    view.use_id.set_result(None)
    tapped = Interaction()

    await tap(view, tapped)

    assert tapped.channel.posts[0]["file"].fp.read() == b"png bytes"


async def test_a_chart_discord_refuses_leaves_the_text_with_share_and_one_use(universe, caplog):
    class Refusing(Interaction):
        async def _send(self, content: str | None = None, **kwargs) -> Message:
            if "file" in kwargs:
                raise missing_permissions()
            return await super()._send(content, **kwargs)

    interaction = Refusing()

    await ReportCommand(universe, FixedClock(NOW), new_counters()).run(interaction, "ABCD")

    _, (_, sent) = interaction.calls  # the defer and one answer
    assert "file" not in sent and sent["ephemeral"] is True
    assert sent["embed"].description == "The chart is unavailable."
    assert list(fields(sent)) == ["Popularity", "Price", "Volume", "Options", "Past surges"]
    assert "could not attach the chart of the Report on ABCD" in caplog.text
    assert await uses(universe) == [(7, NOW, False)]

    tapped = Interaction()
    await tap(sent["view"], tapped)

    (post,) = tapped.channel.attempts  # the chart is not tried again
    assert post["embed"] is sent["embed"] and "file" not in post
    assert await uses(universe) == [(7, NOW, True)]


async def test_share_without_attach_files_posts_the_text_once(universe, caplog):
    sent = await report(universe, "ABCD")
    channel = Channel()
    channel.refuses_files = True
    first, second = Interaction(channel=channel), Interaction(channel=channel)

    await asyncio.gather(tap(sent["view"], first), tap(sent["view"], second))

    (post,) = channel.posts
    assert "file" not in post
    assert post["embed"].description == "The chart is unavailable."
    assert post["embed"].to_dict()["fields"] == sent["embed"].to_dict()["fields"]
    assert post["content"] == "Shared by <@7>" and post["silent"] is True
    assert sent["embed"].description is None  # the private answer still has its chart
    assert first.calls == [("edit", {"view": None})]
    assert "could not share a Report with its chart" in caplog.text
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
    await ReportCommand(universe, FixedClock(NOW), new_counters()).run(interaction, "ABCD")
    view = interaction.calls[1][1]["view"]

    await view.on_timeout()

    assert 10 * 60 < view.timeout < 15 * 60
    assert interaction.message.edits == [{"view": None}]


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
    command = ReportCommand(universe, FixedClock(later), new_counters())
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

    assert sent["embed"].title == "ABCD · Example Corp"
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
    assert tapped.calls == [("edit", {"view": None})]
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


# -- past surges and the Track record ----------------------------------------------------------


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
                   version: str = "2", count: int = 40) -> None:
    """What the nightly job of `version` stored: its Outcomes and Track record."""
    async with session_factory() as session:
        repo = TrackRecordRepository(session)
        await repo.replace_outcomes(POPULARITY_SURGE, version, [o for case in cases for o in case])
        await repo.upsert(
            [
                TrackRecord(
                    trigger=POPULARITY_SURGE, rule_version=version, horizon=horizon, computed_at=at,
                    cases=count, live_cases=2, outcomes=count, share_at_2x=0.25, ordinary_share=0.1,
                    median_multiple=1.4, median_excess=0.012,
                )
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


def surge_rows(sent: dict) -> list[list[str]]:
    lines = section(sent, "Past surges")[1].split("\n")
    assert lines[0] == "```"
    table = lines[1 : lines.index("```", 1)]
    assert max(len(row) for row in table) <= 32  # a phone's code block
    return [row.split() for row in table]


async def test_the_latest_five_past_surges_are_listed_with_their_moves(universe):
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

    name, value = section(sent, "Past surges")
    assert name == "Past surges (7 since March, moves vs SPY after each)"
    assert surge_rows(sent) == [
        ["1d", "5d", "20d"],
        ["Dec", "17", "*", "n/a", "due", "due"],
        ["Nov", "12", "*", "-0.8%", "-3.2%", "+150%"],
        ["Oct", "7", "+1.0%", "+2.0%", "+3.0%"],
        ["Oct", "6", "+1.0%", "+2.0%", "+3.0%"],
        ["Oct", "5", "+1.0%", "+2.0%", "+3.0%"],
    ]
    assert value.endswith("* posted as an Alert")
    assert "median" not in value and "average" not in value


async def test_a_posted_alert_is_listed_before_anything_is_measured(universe):
    await spy_bars(universe)
    await posted(universe, LAST)

    sent = await report(universe, "ABCD")

    assert section(sent, "Past surges")[0] == "Past surges (1, moves vs SPY after each)"
    assert surge_rows(sent)[1] == ["Dec", "18", "*", "due", "due", "due"]
    assert fields(sent)["Track record: Popularity surge"] == "Not measured yet for this Trigger version."


async def test_only_the_rule_version_most_recently_measured_is_used(universe):
    await spy_bars(universe)
    await measured(universe, outcomes(date(2026, 11, 2), 0.01, version="1"), at=FETCHED - timedelta(days=9),
                   version="1", count=99)
    await measured(universe, outcomes(date(2026, 11, 3), 0.02))

    sent = await report(universe, "ABCD")

    assert [row[:2] for row in surge_rows(sent)[1:]] == [["Nov", "3"]]
    assert fields(sent)["Track record: Popularity surge"].startswith("40 cases")


async def test_a_stock_with_no_past_surge_says_so_and_has_no_track_record(universe):
    await store_popularity(universe, listing("OTHER", polls(date(2025, 3, 3), 1), rank=1, mentions=9))
    await measured(universe, outcomes(date(2026, 11, 3), 0.02, symbol="NEWC"))

    sent = await report(universe, "ABCD")

    assert fields(sent)["Past surges"] == "No past surge since March 2025."
    assert not any(name.startswith("Track record") for name in fields(sent))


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
    shown = render(PendingAlert(id=1, alert=alert), records)
    assert sent["embed"].fields[-1].name == "Track record: Popularity surge"
    assert sent["embed"].fields[-1].value == next(f.value for f in shown.fields if f.name == "Track record")


async def test_every_past_surge_in_the_charts_range_is_marked(universe, figures):
    await spy_bars(universe)
    days = [date(2026, 11, d) for d in (2, 3, 4, 5, 6, 9)]
    await measured(universe, outcomes(date(2026, 8, 3), 0.01), *[outcomes(day, 0.01) for day in days])
    await posted(universe, days[0])

    await report(universe, "ABCD")

    [figure] = figures
    marks = {
        collection.get_label(): (
            sorted(num2date(x).date() for x, _ in collection.get_offsets()),
            len(collection.get_facecolor()) > 0 and collection.get_facecolor()[0][3] > 0,
        )
        for collection in figure.axes[0].collections
    }
    assert marks == {
        "surge posted as an Alert": ([days[0]], True),
        "surge not posted": (days[1:], False),
    }


async def test_the_report_with_every_section_filled_fits_discord_and_a_phone(universe):
    await store_bars(universe, series("ABCD", rising(261, 0.03)), series("SPY", [100.0] * 261))
    before = baseline_polls()
    await store_popularity(universe, listing("ABCD", [*before, NOW], rank=85, mentions=60))
    # The longest lines an options section has.
    big = [
        contract(far, strike, side, volume=999_999, symbol="ABCD")
        for far, strike in ((date(2028, 1, 21), 1_234.5), (date(2028, 1, 21), 1_240.0))
        for side in ("C", "P")
    ]
    await store_chain(universe, LAST, big)
    await settle(universe, LAST, dict.fromkeys(big, 999_999))
    await settle(universe, DAY_BEFORE, dict.fromkeys(big, 999_999))
    days = sessions(8, date(2026, 11, 30))
    await measured(universe, *[outcomes(day, 0.99, -0.99, 12.5) for day in days])
    for day in days:
        await posted(universe, day)

    embed = (await report(universe, "ABCD"))["embed"]

    assert [f.name.split(" (")[0] for f in embed.fields] == [
        "Popularity", "Price", "Volume", "Options", "Past surges", "Track record: Popularity surge",
    ]
    assert len(embed) <= 6000
    assert all(len(f.name) <= 256 and len(f.value) <= 1024 for f in embed.fields)
    for field in embed.fields:
        if "```" in field.value:
            table = field.value.split("```")[1]
            assert max(len(row) for row in table.split("\n")) <= 32
            assert "..." not in field.value


async def test_past_surges_that_cannot_be_read_say_so(universe, monkeypatch, caplog):
    def broken(*args, **kwargs):
        raise RuntimeError("planted")

    monkeypatch.setattr(rs_bot.report, "past_surges", broken)

    sent = await report(universe, "ABCD")

    assert fields(sent)["Past surges"] == fields(sent)["Track record"] == "This section could not be read."
    assert "file" in sent
    assert "Past surges section of the Report on ABCD" in caplog.text


@pytest.mark.parametrize("alerted", [True, False])
async def test_spys_past_surges_say_they_are_not_measured(universe, figures, alerted):
    await store_bars(universe, series("SPY", [100.0] * 80))
    await store_popularity(universe, listing("OTHER", polls(date(2026, 3, 3), 1), rank=1, mentions=9))
    await measured(universe, outcomes(date(2026, 11, 3), 0.02))
    if alerted:
        # Of an older rule version than the measured one, so no measurement covers it.
        await posted(universe, date(2026, 11, 12), symbol="SPY", version="1")

    sent = await report(universe, "SPY")

    assert fields(sent)["Past surges"] == "SPY's surges are not measured, because moves are measured against SPY."
    assert ("Track record: Popularity surge" in fields(sent)) is alerted
    [figure] = figures
    marks = {
        collection.get_label(): [num2date(x).date() for x, _ in collection.get_offsets()]
        for collection in figure.axes[0].collections
    }
    assert marks == ({"surge posted as an Alert": [date(2026, 11, 12)]} if alerted else {})


async def test_an_alert_of_an_older_rule_version_alone_still_brings_the_track_record(universe):
    await spy_bars(universe)
    await posted(universe, date(2026, 11, 12), version="1")
    await measured(universe, outcomes(date(2026, 11, 3), 0.02, symbol="NEWC"))

    sent = await report(universe, "ABCD")

    assert fields(sent)["Past surges"].startswith("No past surge")
    assert fields(sent)["Track record: Popularity surge"].startswith("40 cases")


@pytest.mark.parametrize(("module", "broken"), [
    (rs_bot.report, "security_name"), (rs_bot.report, "price_reading"), (rs_bot.report, "past_surges"),
    (rs_bot.render, "draw_chart"),
])
async def test_a_part_that_cannot_be_read_or_drawn_is_counted(universe, monkeypatch, module, broken):
    def fail(*args, **kwargs):
        raise RuntimeError("planted")

    monkeypatch.setattr(module, broken, fail)
    counters = new_counters()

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

    assert section(sent, "Volume")[1] == "1.0K shares; its normal is no shares at all, so there is no multiple"


# -- options activity --------------------------------------------------------------------------

SESSION = LAST  # Friday, Dec 18
EVENING = datetime(2026, 12, 18, 23, 10, tzinfo=UTC)
EXPIRY = date(2027, 1, 15)


def contract(
    expiry: date, strike: float, side: str, *, symbol: str = "ABCD", volume: int = 0,
    bid: float = 1.0, ask: float = 1.1, price: float | None = 25.0, **overrides,
) -> OptionContract:
    values = {
        "underlying": symbol, "option_symbol": f"{symbol:<6}{expiry:%y%m%d}{side}{int(strike * 1000):08}",
        "expiry": expiry, "strike": strike, "put_call": side, "bid": bid, "ask": ask, "last": 0.0,
        "mark": 0.0, "bid_size": 1, "ask_size": 1, "last_size": 0, "volume": volume,
        "quote_time": None, "trade_time": None, "iv": None, "delta": None,
        "gamma": None, "theta": None, "vega": None, "rho": None, "underlying_price": price,
        "multiplier": 100, "expiration_type": "S", "non_standard": False,
    } | overrides
    return OptionContract(**values)


async def store_chain(
    session_factory, day: date, contracts: list[OptionContract] | None = None, *, symbol: str = "ABCD",
    status: FetchStatus | None = None, fetched_at: datetime | None = None,
) -> None:
    contracts = contracts or []
    record = ChainFetchRecord(
        session_date=day, chain_pass=ChainPass.EVENING, underlying=symbol,
        status=status or (FetchStatus.OK if contracts else FetchStatus.EMPTY), attempts=1,
        contract_count=len(contracts),
        fetched_at=fetched_at or datetime.combine(day, datetime.min.time(), tzinfo=UTC) + timedelta(hours=23),
    )
    async with session_factory() as session:
        await ChainRepository(session).store(record, contracts)
        await session.commit()


DAY_BEFORE = date(2026, 12, 17)
# The mornings after the day before the session, and after the session itself (a Monday).
SETTLED_AT = {
    DAY_BEFORE: datetime(2026, 12, 18, 12, 30, tzinfo=UTC), SESSION: datetime(2026, 12, 21, 12, 30, tzinfo=UTC)
}


async def settle(
    session_factory, day: date, held: dict[OptionContract, int] | None = None, *, status: FetchStatus = FetchStatus.OK
) -> None:
    """The morning pass's open interest for `day`, or its record of having none."""
    held = held or {}
    record = ChainFetchRecord(
        session_date=day, chain_pass=ChainPass.MORNING, underlying="ABCD", status=status, attempts=1,
        contract_count=len(held), fetched_at=SETTLED_AT[day],
    )
    rows = [OpenInterest(underlying="ABCD", option_symbol=c.option_symbol, open_interest=n) for c, n in held.items()]
    async with session_factory() as session:
        await ChainRepository(session).store_open_interest(record, rows)
        await session.commit()


def chain_of_the_session() -> list[OptionContract]:
    return [
        contract(EXPIRY, 25.0, "C", volume=4_200, bid=0.80, ask=0.90),
        contract(EXPIRY, 25.0, "P", volume=2_000, bid=0.70, ask=0.75),
        contract(EXPIRY, 30.0, "C", volume=8_200, bid=0.05, ask=0.10),
        contract(EXPIRY, 20.0, "P", volume=1_100, bid=0.05, ask=0.10),
        # Expires within 7 days, so its quotes are not the priced-in move's.
        contract(date(2026, 12, 24), 25.0, "C", volume=0, bid=9.0, ask=9.1),
    ]


def held_before() -> dict[OptionContract, int]:
    """What the session before the chain's settled at, contract by contract."""
    return dict(zip(chain_of_the_session(), (610, 300, 83_000, 40_000, 90), strict=True))


async def store_history(session_factory, totals: list[int | None]) -> None:
    """One evening chain per earlier session; None is a Tombstone."""
    for day, total in zip(sessions(len(totals), date(2026, 12, 17)), totals, strict=True):
        if total is None:
            await store_chain(session_factory, day, status=FetchStatus.FAILED)
        else:
            await store_chain(session_factory, day, [contract(EXPIRY, 25.0, "C", volume=total)] if total else [])


async def options(session_factory, ticker: str = "ABCD", now: datetime = NOW) -> tuple[str, str]:
    return section(await report(session_factory, ticker, now=now), "Options")


async def test_the_options_section_shows_the_latest_evening_chain(universe):
    await spy_bars(universe)
    # The oldest session is past the 60 the normal is taken over.
    await store_history(universe, [10**9] + [5_500] * 60)
    await store_chain(universe, SESSION, chain_of_the_session())
    await settle(universe, DAY_BEFORE, held_before())

    sent = await report(universe, "ABCD")

    names = [f.name for f in sent["embed"].fields]
    assert names[names.index("Options (session of Fri Dec 18)") - 1].startswith("Volume")
    assert fields(sent)["Options (session of Fri Dec 18)"].split("\n") == [
        "Calls 12,400 · Puts 3,100 (80% calls)",
        "15,500 contracts, 2.8x its normal 5,500",
        "Open interest (Thu Dec 17): 83,700 calls, 40,300 puts",
        "Priced-in move: ±6.3% by Fri Jan 15",
        "Most traded",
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


async def test_the_totals_are_the_session_befores_until_the_chains_own_has_settled(universe):
    chain = chain_of_the_session()
    await spy_bars(universe)
    # The stock's own stored chains stop well before: the session named is the market's.
    await store_chain(universe, date(2026, 11, 3), status=FetchStatus.EMPTY)
    await store_chain(universe, SESSION, chain)
    await settle(universe, DAY_BEFORE, held_before())
    listed_overnight = contract(EXPIRY, 35.0, "C")
    await settle(universe, SESSION, {**dict.fromkeys(chain[:4], 1_000), listed_overnight: 0})

    before = (await options(universe, now=SETTLED_AT[SESSION] - timedelta(minutes=1)))[1].split("\n")
    after = (await options(universe))[1].split("\n")

    assert before[2] == "Open interest (Thu Dec 17): 83,700 calls, 40,300 puts"
    assert before[4] == "Most traded"
    assert after[2] == "Open interest (Fri Dec 18): 2,000 calls, 2,000 puts"
    # Each contract is still compared with what it had before the session's trades, and that is named.
    assert after[4:6] == ["Most traded (open interest of Thu Dec 17)", "Jan 15 $30 call   8,200 (open interest 83,000)"]


NO_OPEN_INTEREST = [
    (None, "n/a, the morning pass has no record of it"),
    (FetchStatus.FAILED, "n/a, the morning pass could not fetch it"),
    (FetchStatus.REJECTED, "n/a, the morning pass could not fetch it"),
    (FetchStatus.EMPTY, "n/a, the morning pass saw none of these contracts"),
]


@pytest.mark.parametrize(("status", "why"), NO_OPEN_INTEREST)
async def test_open_interest_the_morning_pass_does_not_have_says_why_and_is_never_zero(universe, status, why):
    await spy_bars(universe)
    await store_chain(universe, SESSION, chain_of_the_session())
    if status is not None:
        await settle(universe, DAY_BEFORE, status=status)

    lines = (await options(universe))[1].split("\n")

    assert lines[2] == f"Open interest (Thu Dec 17): {why}"
    assert lines[4:] == ["Most traded", "Jan 15 $30 call   8,200", "Jan 15 $25 call   4,200", "Jan 15 $25 put   2,000"]


@pytest.mark.parametrize(("status", "why"), NO_OPEN_INTEREST)
async def test_the_most_traded_say_why_they_have_none_when_only_the_chains_own_session_settled(universe, status, why):
    await spy_bars(universe)
    await store_chain(universe, SESSION, chain_of_the_session())
    if status is not None:
        await settle(universe, DAY_BEFORE, status=status)
    await settle(universe, SESSION, held_before())

    lines = (await options(universe))[1].split("\n")

    assert lines[2] == "Open interest (Fri Dec 18): 83,700 calls, 40,300 puts"
    assert lines[4:6] == [f"Most traded (open interest of Thu Dec 17 {why})", "Jan 15 $30 call   8,200"]


@pytest.mark.parametrize("status", [FetchStatus.FAILED, FetchStatus.REJECTED, FetchStatus.EMPTY])
async def test_when_the_chains_own_morning_had_nothing_the_session_befores_totals_stay(universe, status):
    await spy_bars(universe)
    await store_chain(universe, SESSION, chain_of_the_session())
    await settle(universe, DAY_BEFORE, held_before())
    await settle(universe, SESSION, status=status)

    assert (await options(universe))[1].split("\n")[2] == "Open interest (Thu Dec 17): 83,700 calls, 40,300 puts"


async def test_a_contract_missing_from_a_good_morning_is_not_zero_and_a_real_zero_is(universe):
    await spy_bars(universe)
    chain = chain_of_the_session()
    await store_chain(universe, SESSION, chain)
    await settle(universe, DAY_BEFORE, {chain[0]: 610, chain[1]: 0})

    lines = (await options(universe))[1].split("\n")

    assert lines[2] == "Open interest (Thu Dec 17): 610 calls, 0 puts"
    assert lines[5:] == [
        "Jan 15 $30 call   8,200 (open interest n/a)",
        "Jan 15 $25 call   4,200 (open interest 610)",
        "Jan 15 $25 put   2,000 (open interest 0)",
    ]


async def test_with_no_spy_bars_the_session_before_is_not_known(universe):
    await store_chain(universe, SESSION, [contract(EXPIRY, 25.0, "C")])
    await settle(universe, DAY_BEFORE, {contract(EXPIRY, 25.0, "C"): 5})

    lines = (await options(universe))[1].split("\n")

    assert lines[0] == "Calls 0 · Puts 0"
    assert lines[2] == "Open interest (the session before): n/a, that session is not known"
    assert "Most traded" not in lines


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
        contract(EXPIRY, 25.0, "C", volume=2, non_standard=True, option_symbol="ABCD1"),
    ])

    assert (await options(universe))[1].split("\n")[-2:] == [
        "Jan 15 $25 call   3",
        "Jan 15 $25 call (adjusted)   2",
    ]


async def test_a_thread_report_has_the_options_section(universe):
    await store_chain(universe, SESSION, chain_of_the_session())

    built = await rs_bot.report.build_report(
        universe, "ABCD", NOW, counters=new_counters(), at_alert=("Price at the Alert", "$25.00")
    )

    assert [f.name.split(" (")[0] for f in built.embed.fields] == [
        "Price at the Alert", "Popularity", "Price", "Volume", "Options", "Past surges",
    ]


async def test_an_options_section_that_fails_says_so(universe, monkeypatch, caplog):
    await store_chain(universe, SESSION, chain_of_the_session())

    def broken(*args, **kwargs):
        raise RuntimeError("planted")

    monkeypatch.setattr(rs_bot.report, "options_activity", broken)

    assert await options(universe) == ("Options", "This section could not be read.")
    assert "Options section of the Report on ABCD" in caplog.text
