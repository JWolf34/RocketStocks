"""`/report`, from a typed ticker to the message sent.

The database is real, the clock fixed and every row synthetic; the interaction is a
stand-in that records what Discord would be told.
"""

import asyncio
import logging
from datetime import UTC, date, datetime, timedelta
from types import SimpleNamespace

import discord
import pytest
from discord import app_commands
from sqlalchemy import select

import rs_bot.report
from rs_bot.commands import register_commands
from rs_bot.pings import PingRoles
from rs_bot.report import Report
from rs_bot.report_command import FAILED, NO_UNIVERSE, NOT_TRACKED, ReportCommand
from rs_bot.report_share import SHARE_FAILED, ReportUses, ShareView
from rs_bot.schwab_auth import SchwabAuthFlow
from rs_bot.testing import FixedClock
from rs_domain import StoredDailyBar, UniverseCounts, UniverseListing, UniverseSnapshot
from rs_persistence import (
    DailyBarRepository,
    ReportUseRepository,
    ReportUseRow,
    UniverseRepository,
)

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

    async def send(self, **kwargs) -> None:
        await asyncio.sleep(0)  # so a second tap can arrive while the first is posting
        if self.refuses:
            raise discord.Forbidden(SimpleNamespace(status=403, reason="Forbidden"), "Missing Permissions")
        self.posts.append(kwargs)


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
    assert "Unusual" not in text and "file" not in sent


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


async def test_a_stock_with_no_bars_says_so_in_both_sections(universe):
    sent = await report(universe, "ABCD")
    assert fields(sent) == {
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
    assert built.embed.fields[0].name == "Price (closed Fri Dec 18 at $10.00)"
    assert "behind" not in built.embed.fields[0].value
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
        return [(r.member_id, r.used_at, r.shared) for r in rows]


async def tap(view: ShareView, interaction: Interaction) -> None:
    (button,) = view.children
    assert button.label == "Share"
    await button.callback(interaction)


async def test_share_posts_the_same_report_where_the_command_was_run(universe):
    await store_bars(universe, series("ABCD", [10.0] * 30), series("SPY", [100.0] * 30))
    sent = await report(universe, "ABCD")
    await store_bars(universe, [bar("ABCD", NOW.date(), 99.0, 1)])  # a rebuild would show this
    thread = Channel()
    tapped = Interaction(channel=thread)

    await tap(sent["view"], tapped)

    (post,) = thread.posts
    assert post["embed"] is sent["embed"]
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
    await ReportCommand(universe, FixedClock(NOW)).run(interaction, "ABCD")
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
    command = ReportCommand(universe, FixedClock(later))
    other = Interaction(member=8)
    await command.run(other, "BRK.B")

    assert await uses(universe) == [(7, NOW, False), (8, later, False)]

    await tap(first["view"], Interaction())

    assert await uses(universe) == [(7, NOW, True), (8, later, False)]


async def test_the_usage_record_holds_no_ticker_and_neither_does_the_log(universe, caplog):
    with caplog.at_level(logging.INFO):
        sent = await report(universe, "BRK.B")
        await tap(sent["view"], Interaction())

    assert set(ReportUseRow.__table__.columns.keys()) == {"id", "member_id", "used_at", "shared"}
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
