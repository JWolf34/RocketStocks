"""`/report`, from a typed ticker to the message sent.

The database is real, the clock fixed and every row synthetic; the interaction is a
stand-in that records what Discord would be told.
"""

import logging
import math
import threading
from datetime import UTC, date, datetime, timedelta
from types import SimpleNamespace

import discord
import pytest
from discord import app_commands
from matplotlib.dates import num2date

import rs_bot.chart
import rs_bot.report
from rs_analysis.popularity import CHART_DAYS
from rs_bot.commands import register_commands
from rs_bot.pings import PingRoles
from rs_bot.report import Report
from rs_bot.report_command import FAILED, NO_UNIVERSE, NOT_TRACKED, ReportCommand
from rs_bot.schwab_auth import SchwabAuthFlow
from rs_bot.testing import FixedClock
from rs_domain import (
    PopularityOrigin,
    PopularitySnapshot,
    StoredDailyBar,
    UniverseCounts,
    UniverseListing,
    UniverseSnapshot,
    eastern_day_start,
)
from rs_persistence import DailyBarRepository, PopularityRepository, UniverseRepository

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


async def store_universe(session_factory, listings: dict[str, str], day: date = LAST) -> None:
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
                optionable=False,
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


class Interaction:
    def __init__(self) -> None:
        self.calls: list[tuple[str, dict]] = []
        self.response = SimpleNamespace(defer=self._defer)
        self.followup = SimpleNamespace(send=self._send)

    async def _defer(self, **kwargs) -> None:
        self.calls.append(("defer", kwargs))

    async def _send(self, content: str | None = None, **kwargs) -> None:
        self.calls.append(("send", {"content": content, **kwargs}))


async def report(session_factory, ticker: str, now: datetime = NOW) -> dict:
    """What `/report ticker` answered, having checked that only the caller sees it."""
    interaction = Interaction()
    await ReportCommand(session_factory, FixedClock(now)).run(interaction, ticker)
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

    built = await rs_bot.report.build_report(universe, "ABCD", NOW)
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
        await ReportCommand(universe, FixedClock(NOW)).suggest("abcd")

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
    command = ReportCommand(session_factory, FixedClock(NOW))

    found = await command.suggest("cat")

    assert [c.value for c in found] == ["CAT", "CATO", "BOB", "DOG"]
    assert found[0].name == "CAT · Caterpillar"
    assert [c.value for c in await command.suggest("$brk/")] == ["BRK.B"]
    assert [c.value for c in await command.suggest("_plot")] == ["DOG"]
    assert await command.suggest("%") == []


async def test_suggestions_stop_at_25_and_come_from_the_latest_universe(session_factory):
    await store_universe(session_factory, {"AOLD": "Gone"}, day=date(2026, 12, 17))
    await store_universe(session_factory, {f"A{n:02}": "N" * 200 for n in range(30)})

    found = await ReportCommand(session_factory, FixedClock(NOW)).suggest("a")

    assert [c.value for c in found] == [f"A{n:02}" for n in range(25)]
    assert max(len(c.name) for c in found) == 100


async def test_report_is_for_every_member_in_the_server_only(universe):
    tree = app_commands.CommandTree(discord.Client(intents=discord.Intents.default()))
    register_commands(
        tree,
        flow=SchwabAuthFlow(universe),
        pings=PingRoles(universe),
        reports=ReportCommand(universe, FixedClock(NOW)),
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

    monkeypatch.setattr(rs_bot.report, "draw_chart", broken)

    sent = await report(universe, "ABCD")

    assert "file" not in sent
    assert sent["embed"].description == "The chart is unavailable."
    assert list(fields(sent)) == ["Popularity", "Price", "Volume"]
    assert "chart of the Report on ABCD" in caplog.text


async def test_a_chart_discord_refuses_leaves_the_text(universe, caplog):
    class Refusing(Interaction):
        async def _send(self, content: str | None = None, **kwargs) -> None:
            if "file" in kwargs:
                response = SimpleNamespace(status=403, reason="Forbidden")
                raise discord.Forbidden(response, "Missing Permissions")
            await super()._send(content, **kwargs)

    interaction = Refusing()

    await ReportCommand(universe, FixedClock(NOW)).run(interaction, "ABCD")

    _, sent = interaction.calls[-1]
    assert "file" not in sent and sent["ephemeral"] is True
    assert sent["embed"].description == "The chart is unavailable."
    assert list(fields(sent)) == ["Popularity", "Price", "Volume"]
    assert "could not attach the chart of the Report on ABCD" in caplog.text


def test_a_report_with_an_image_sends_it_as_a_fresh_file_each_time():
    finished = Report(discord.Embed(title="ABCD"), image=b"png bytes")

    first, second = finished.message(), finished.message()

    assert first["embed"] is finished.embed
    assert first["file"] is not second["file"]
    assert first["file"].fp.read() == second["file"].fp.read() == b"png bytes"
    assert Report(discord.Embed()).message().keys() == {"embed"}
