"""`/trade positions`, from the interaction to the message sent.

The database is real and the clock fixed; the fills, readings and daily bars are stored rows.
"""

import asyncio
from datetime import UTC, date, datetime, timedelta
from decimal import Decimal
from types import SimpleNamespace

import discord
from discord import app_commands
from sqlalchemy import select

from rs_bot.channels import ChannelSettings
from rs_bot.commands import register_commands
from rs_bot.counters import new_counters
from rs_bot.pings import PingRoles
from rs_bot.positions import (
    NO_ACCOUNT,
    READ_FAILED,
    SHARE_FAILED,
    SHARED_IN_PART,
    SHOW_FAILED,
    PositionsCommand,
)
from rs_bot.report_command import ReportCommand
from rs_bot.schwab_auth import SchwabAuthFlow
from rs_bot.testing import FixedClock
from rs_bot.trade import TradeCommand
from rs_domain import (
    IntradayPoll,
    IntradayReading,
    PaperFill,
    ReadingOrigin,
    StoredDailyBar,
    TradeSide,
)
from rs_persistence import (
    DailyBarRepository,
    IntradayRepository,
    PaperTradeRepository,
    PaperViewRow,
)

# Monday 6 July 2026; New York is four hours behind, and Friday 3 July was a holiday.
NOW = datetime(2026, 7, 6, 15, 20, tzinfo=UTC)  # 11:20 Eastern
EVENING = datetime(2026, 7, 7, 0, 30, tzinfo=UTC)  # Monday 20:30 Eastern, after the bars
THURSDAY = date(2026, 7, 2)
MONDAY = date(2026, 7, 6)
FILLED_AT = datetime(2026, 7, 6, 14, 30, tzinfo=UTC)  # 10:30 Eastern
MARK = datetime(2026, 7, 6, 15, 15, tzinfo=UTC)
PLAYER = 7


def stamp(moment: datetime) -> str:
    unix = int(moment.timestamp())
    return f"<t:{unix}:f> (<t:{unix}:R>)"


async def filled(
    session_factory,
    symbol: str,
    shares: int,
    price: str,
    *,
    side: TradeSide = TradeSide.BUY,
    at: datetime = FILLED_AT,
    player: int = PLAYER,
) -> None:
    async with session_factory() as session:
        repo = PaperTradeRepository(session)
        request_id = await repo.request(player, symbol, side, shares, at)
        await repo.fill(
            PaperFill(
                request_id=request_id,
                player_id=player,
                symbol=symbol,
                side=side,
                shares=shares,
                price=Decimal(price),
                traded_at=at,
                filled_at=at,
            )
        )
        await session.commit()


async def polled(session_factory, mark: datetime, **prices: float) -> None:
    """A poll at `mark` and its readings."""
    async with session_factory() as session:
        repo = IntradayRepository(session)
        await repo.insert_readings(
            IntradayReading(
                polled_at=mark,
                symbol=symbol,
                price=price,
                previous_close=None,
                volume=1,
                quote_time=mark,
                origin=ReadingOrigin.LIVE,
            )
            for symbol, price in prices.items()
        )
        await repo.record_poll(
            IntradayPoll(polled_at=mark, asked=len(prices), read=len(prices), failed=0, completed_at=mark)
        )
        await session.commit()


async def closed(session_factory, day: date, **prices: float) -> None:
    async with session_factory() as session:
        await DailyBarRepository(session).insert_many(
            [
                StoredDailyBar(
                    symbol=symbol,
                    session_date=day,
                    open=price,
                    high=price,
                    low=price,
                    close=price,
                    volume=1,
                    fetched_at=NOW,
                    adjusted=True,
                )
                for symbol, price in prices.items()
            ]
        )
        await session.commit()


class Message:
    def __init__(self) -> None:
        self.edits: list[dict] = []

    async def edit(self, **kwargs) -> None:
        self.edits.append(kwargs)


class Channel:
    def __init__(self) -> None:
        self.posts: list[dict] = []
        self.fails = False
        self.takes = None  # how many posts it accepts before failing

    async def send(self, **kwargs) -> None:
        await asyncio.sleep(0)  # so a second tap can arrive while the first is posting
        if self.fails or len(self.posts) == self.takes:
            raise discord.DiscordServerError(SimpleNamespace(status=502, reason="Bad Gateway"), "")
        self.posts.append(kwargs)


class Interaction:
    def __init__(self, user: int = PLAYER, channel: Channel | None = None) -> None:
        self.calls: list[tuple[str, dict]] = []
        self.user = SimpleNamespace(id=user, mention=f"<@{user}>")
        self.channel = channel or Channel()
        self.response = SimpleNamespace(defer=self._defer, edit_message=self._edit)
        self.followup = SimpleNamespace(send=self._send)

    async def _defer(self, **kwargs) -> None:
        self.calls.append(("defer", kwargs))

    async def _edit(self, **kwargs) -> None:
        self.calls.append(("edit", kwargs))

    async def _send(self, content: str | None = None, **kwargs) -> Message:
        self.calls.append(("send", {"content": content, **kwargs}))
        return Message()


async def positions(session_factory, now: datetime = NOW, user: int = PLAYER) -> list[dict]:
    """What `/trade positions` answered, having checked that only the caller sees it."""
    interaction = Interaction(user)
    await PositionsCommand(session_factory, FixedClock(now)).run(interaction)
    (first, deferred), *sent = interaction.calls
    assert (first, deferred) == ("defer", {"ephemeral": True, "thinking": True})
    assert sent and all(kind == "send" and message["ephemeral"] is True for kind, message in sent)
    return [message for _, message in sent]


def fields(message: dict) -> dict[str, list[str]]:
    return {f.name: f.value.split("\n") for f in message["embed"].fields}


async def views(session_factory) -> list[tuple]:
    async with session_factory() as session:
        rows = await session.scalars(select(PaperViewRow).order_by(PaperViewRow.id))
        return [(r.discord_user_id, r.viewed_at, r.view) for r in rows]


async def test_in_market_hours_holdings_are_valued_from_the_latest_reading(session_factory):
    await filled(session_factory, "NVDA", 10, "182.40")
    await filled(session_factory, "AAPL", 2, "200")
    await filled(session_factory, "NVDA", 99, "1", player=8)  # another player's
    await closed(session_factory, THURSDAY, NVDA=150.0, AAPL=150.0, SPY=600.0)
    await polled(session_factory, MARK - timedelta(minutes=15), NVDA=185.0, AAPL=199.0)
    await polled(session_factory, MARK, NVDA=190.0, AAPL=210.0)

    (answer,) = await positions(session_factory)

    assert answer["embed"].title == "Positions"
    assert answer["embed"].description.split("\n") == [
        "Account value **$10,096.00** (+1.0%)",
        "Cash $7,776.00",
        f"Oldest price used: {stamp(MARK)}",
    ]
    assert list(fields(answer).items()) == [
        (
            "NVDA · 10 shares",
            ["Value $1,900.00", "Gain +$76.00 (+4.2%)", "Average $182.40, price $190.00", f"As of {stamp(MARK)}"],
        ),
        (
            "AAPL · 2 shares",
            ["Value $420.00", "Gain +$20.00 (+5.0%)", "Average $200.00, price $210.00", f"As of {stamp(MARK)}"],
        ),
    ]
    assert await views(session_factory) == [(PLAYER, NOW, "positions")]


async def test_after_the_bars_a_loss_is_valued_from_the_daily_close(session_factory):
    await filled(session_factory, "NVDA", 10, "182.40")
    await polled(session_factory, MARK, NVDA=190.0)
    await closed(session_factory, MONDAY, NVDA=170.0, SPY=600.0)

    (answer,) = await positions(session_factory, EVENING)

    assert answer["embed"].description.split("\n") == [
        "Account value **$9,876.00** (-1.2%)",
        "Cash $8,176.00",
        "Oldest price used: close of Mon Jul 6",
    ]
    assert fields(answer)["NVDA · 10 shares"] == [
        "Value $1,700.00",
        "Gain -$124.00 (-6.8%)",
        "Average $182.40, price $170.00",
        "Close of Mon Jul 6",
    ]


async def test_a_fill_newer_than_the_stored_prices_values_the_holding(session_factory):
    await filled(session_factory, "NVDA", 10, "182.40", at=MARK - timedelta(minutes=30))
    await polled(session_factory, MARK, NVDA=190.0)
    await filled(session_factory, "NVDA", 4, "195", side=TradeSide.SELL, at=MARK + timedelta(minutes=2))

    (answer,) = await positions(session_factory)

    assert fields(answer)["NVDA · 6 shares"] == [
        "Value $1,170.00",
        "Gain +$75.60 (+6.9%)",
        "Average $182.40, price $195.00",
        f"Your fill price, as of {stamp(MARK + timedelta(minutes=2))}",
    ]


async def test_an_old_price_and_a_missing_price_are_labelled_and_never_zero(session_factory):
    await filled(session_factory, "OLD", 1, "5", at=datetime(2026, 7, 1, 14, 30, tzinfo=UTC))
    await filled(session_factory, "NONE", 3, "0.5", at=datetime(2026, 7, 2, 14, 30, tzinfo=UTC))
    await closed(session_factory, THURSDAY, OLD=6.0)
    await polled(session_factory, MARK)

    (answer,) = await positions(session_factory)

    assert fields(answer)["OLD · 1 share"][-2:] == [
        "Average $5.00, price $6.00",
        "Old price: close of Thu Jul 2",
    ]
    assert fields(answer)["NONE · 3 shares"] == [
        "Value $1.50",
        "Gain +$0.00 (+0.0%)",
        "Average $0.5000, price $0.5000",
        f"Old price: no market price stored yet, so your fill price, as of {stamp(datetime(2026, 7, 2, 14, 30, tzinfo=UTC))}",
    ]
    assert "Oldest price used: " in answer["embed"].description


async def test_a_player_who_sold_everything_still_has_an_account(session_factory):
    await filled(session_factory, "NVDA", 10, "100")
    await filled(session_factory, "NVDA", 10, "110", side=TradeSide.SELL)

    (answer,) = await positions(session_factory)

    assert answer["embed"].description.split("\n") == [
        "Account value **$10,100.00** (+1.0%)",
        "Cash $10,100.00",
        "You hold no stocks.",
    ]
    assert answer["embed"].fields == []


async def test_a_member_with_no_account_is_told_how_to_start(session_factory):
    await filled(session_factory, "NVDA", 10, "100", player=8)

    (answer,) = await positions(session_factory)

    assert answer["content"] == NO_ACCOUNT and "view" not in answer
    assert await views(session_factory) == [(PLAYER, NOW, "positions")]


async def test_positions_that_cannot_be_read_say_so_and_are_not_recorded(session_factory):
    def broken():
        raise ConnectionError("database down")

    (answer,) = await positions(broken)

    assert answer["content"] == READ_FAILED
    assert await views(session_factory) == []


async def test_failing_to_record_the_opening_changes_nothing_the_player_sees(session_factory, caplog):
    await filled(session_factory, "NVDA", 10, "100")
    opened = []

    def reading_only():
        if opened:
            raise ConnectionError("database down")
        opened.append(True)
        return session_factory()

    (answer,) = await positions(reading_only)

    assert answer["embed"].title == "Positions"
    assert "could not record that the positions were opened" in caplog.text


async def shared(session_factory) -> tuple[list[dict], discord.ui.View]:
    sent = await positions(session_factory)
    assert all("view" not in message for message in sent[:-1])
    return sent, sent[-1]["view"]


async def tap(view: discord.ui.View, interaction: Interaction) -> None:
    (button,) = view.children
    assert button.label == "Share"
    await button.callback(interaction)


async def test_share_posts_what_the_player_is_looking_at_once_and_pings_nobody(session_factory):
    await filled(session_factory, "NVDA", 10, "100")
    (answer,), view = await shared(session_factory)
    await polled(session_factory, MARK, NVDA=999.0)  # a rebuild would show this
    channel = Channel()
    first, second = Interaction(channel=channel), Interaction(channel=channel)

    await asyncio.gather(tap(view, first), tap(view, second))

    (post,) = channel.posts
    assert post["embed"] is answer["embed"]
    assert post["content"] == "Shared by <@7>" and post["silent"] is True
    mentions = post["allowed_mentions"]
    assert (mentions.everyone, mentions.users, mentions.roles, mentions.replied_user) == (False,) * 4
    assert first.calls == [("edit", {"view": None})]
    assert view.is_finished()
    assert len(await views(session_factory)) == 1


async def test_more_holdings_than_a_message_takes_are_all_shown_and_shared(session_factory):
    symbols = [f"A{number:02}" for number in range(41)]
    for symbol in symbols:
        await filled(session_factory, symbol, 1, "10")

    sent, view = await shared(session_factory)
    channel = Channel()
    await tap(view, Interaction(channel=channel))

    assert [len(message["embed"].fields) for message in sent] == [20, 20, 1]
    assert [f.name.split()[0] for message in sent for f in message["embed"].fields] == symbols
    assert all(len(message["embed"]) <= 6000 for message in sent)
    assert [post["embed"] for post in channel.posts] == [message["embed"] for message in sent]
    assert [post["content"] for post in channel.posts] == ["Shared by <@7>", None, None]
    assert all(post["silent"] is True for post in channel.posts)


async def test_a_share_that_fails_says_so(session_factory):
    await filled(session_factory, "NVDA", 10, "100")
    _, view = await shared(session_factory)
    tapped = Interaction()
    tapped.channel.fails = True

    await tap(view, tapped)

    assert tapped.calls[-1] == ("send", {"content": SHARE_FAILED, "ephemeral": True})


async def test_a_later_message_that_cannot_be_sent_is_not_called_a_read_failure(session_factory):
    for number in range(21):
        await filled(session_factory, f"A{number:02}", 1, "10")

    class OneEmbed(Interaction):
        async def _send(self, content: str | None = None, **kwargs) -> Message:
            if "view" in kwargs:
                raise discord.DiscordServerError(SimpleNamespace(status=502, reason="Bad Gateway"), "")
            return await super()._send(content, **kwargs)

    interaction = OneEmbed()
    await PositionsCommand(session_factory, FixedClock(NOW)).run(interaction)

    assert interaction.calls[-1] == ("send", {"content": SHOW_FAILED, "ephemeral": True})
    assert await views(session_factory) == [(PLAYER, NOW, "positions")]


async def test_a_share_that_stops_partway_says_only_part_was_shared(session_factory):
    for number in range(21):
        await filled(session_factory, f"A{number:02}", 1, "10")
    _, view = await shared(session_factory)
    tapped = Interaction()
    tapped.channel.takes = 1

    await tap(view, tapped)

    assert len(tapped.channel.posts) == 1
    assert tapped.calls[-1] == ("send", {"content": SHARED_IN_PART, "ephemeral": True})


async def test_an_account_value_never_reads_as_less_than_its_cash(session_factory):
    await filled(session_factory, "SUB", 1, "0.1234")
    await filled(session_factory, "SUB", 1, "0.1284", side=TradeSide.SELL)

    (answer,) = await positions(session_factory)

    assert answer["embed"].description.split("\n")[:2] == ["Account value **$10,000.00** (+0.0%)", "Cash $10,000.00"]


async def test_positions_is_a_trade_subcommand_for_every_member(session_factory):
    await filled(session_factory, "NVDA", 10, "100")
    tree = app_commands.CommandTree(discord.Client(intents=discord.Intents.default()))
    register_commands(
        tree,
        flow=SchwabAuthFlow(session_factory),
        pings=PingRoles(session_factory),
        reports=ReportCommand(session_factory, FixedClock(NOW), new_counters()),
        trades=TradeCommand(session_factory, FixedClock(NOW)),
        channels=ChannelSettings(session_factory, FixedClock(NOW)),
        admin_user_id=None,
    )
    command = tree.get_command("trade").get_command("positions")
    assert command.parameters == []

    interaction = Interaction()
    await command.callback(interaction)

    assert interaction.calls[-1][1]["embed"].title == "Positions"
