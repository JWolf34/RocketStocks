"""`/trade leaderboard`, from the interaction to the message sent.

The database is real and the clock fixed; the fills, readings and daily bars are stored rows,
and Discord's member list is faked.
"""

import asyncio
from datetime import UTC, date, datetime, timedelta
from decimal import Decimal
from types import SimpleNamespace

import discord
import pytest
from discord import app_commands
from sqlalchemy import select

from rs_bot.channels import ChannelSettings
from rs_bot.commands import register_commands
from rs_bot.counters import new_counters
from rs_bot.feedback import FeedbackCommand
from rs_bot.leaderboard import LeaderboardCommand
from rs_bot.paper_render import (
    LEADERBOARD_READ_FAILED,
    LEADERBOARD_SHARE_FAILED,
    LEADERBOARD_SHARED_IN_PART,
    LEADERBOARD_SHOW_FAILED,
    NOBODY,
)
from rs_bot.pings import PingRoles
from rs_bot.positions import PositionsCommand
from rs_bot.posting import PostingSettings
from rs_bot.report_command import ReportCommand
from rs_bot.schwab_auth import SchwabAuthFlow
from rs_bot.setup_show import SetupOverview
from rs_bot.testing import FakeMessenger, FixedClock
from rs_bot.trade import TradeCommand
from rs_domain import (
    ClosedPosition,
    IntradayPoll,
    IntradayReading,
    PaperFill,
    ReadingOrigin,
    SplitHold,
    StoredDailyBar,
    TradeSide,
)
from rs_persistence import (
    DailyBarRepository,
    IntradayRepository,
    PaperSplitRepository,
    PaperTradeRepository,
    PaperViewRow,
)
from rs_sources.calendar import ExchangeCalendar

# Monday 6 July 2026; New York is four hours behind, and Friday 3 July was a holiday.
NOW = datetime(2026, 7, 6, 18, 20, tzinfo=UTC)  # 14:20 Eastern
MARK = datetime(2026, 7, 6, 18, 15, tzinfo=UTC)  # 14:15 Eastern
FILLED_AT = datetime(2026, 7, 6, 14, 30, tzinfo=UTC)
BEFORE_THE_HOLD = datetime(2026, 7, 2, 14, 30, tzinfo=UTC)
THURSDAY = date(2026, 7, 2)
MONDAY = date(2026, 7, 6)
SAM, ALEX, KIM = 1, 2, 3
NAMES = {SAM: "Sam", ALEX: "Alex", KIM: "Kim"}
# SPY's price at the mark, and at each player's first fill: up 12.3% and 2.5% since.
SPY_NOW = 1151.075
SAM_SPY, ALEX_SPY = "1025", "1123"


async def filled(
    session_factory,
    player: int,
    symbol: str,
    shares: int,
    price: str,
    *,
    spy: str | None = None,
    side: TradeSide = TradeSide.BUY,
    at: datetime = FILLED_AT,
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
                spy_price=None if spy is None else Decimal(spy),
            )
        )
        await session.commit()


async def polled(session_factory, mark: datetime, **prices: float) -> None:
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


async def two_players(session_factory, *, at: datetime = FILLED_AT) -> None:
    """Alex joined the Wednesday before Sam; Sam is ahead."""
    await filled(session_factory, ALEX, "AAPL", 10, "100", spy=ALEX_SPY, at=datetime(2026, 7, 1, 14, 30, tzinfo=UTC))
    await filled(session_factory, SAM, "NVDA", 10, "100", spy=SAM_SPY, at=at)
    await polled(session_factory, MARK, NVDA=284.0, AAPL=220.0, SPY=SPY_NOW)


class Guild:
    """The members still in the server."""

    def __init__(self, names: dict[int, str] | None = None) -> None:
        self.names = NAMES if names is None else names
        self.fails = False

    async def fetch_member(self, user_id: int):
        if self.fails:
            raise discord.DiscordServerError(SimpleNamespace(status=502, reason="Bad Gateway"), "")
        if user_id not in self.names:
            raise discord.NotFound(SimpleNamespace(status=404, reason="Not Found"), "Unknown Member")
        return SimpleNamespace(display_name=self.names[user_id])


class Channel:
    def __init__(self) -> None:
        self.posts: list[dict] = []
        self.takes = None  # how many posts it accepts before failing

    async def send(self, **kwargs) -> None:
        await asyncio.sleep(0)  # so a second tap can arrive while the first is posting
        if len(self.posts) == self.takes:
            raise discord.DiscordServerError(SimpleNamespace(status=502, reason="Bad Gateway"), "")
        self.posts.append(kwargs)


class Interaction:
    def __init__(self, guild: Guild | None = None, user: int = KIM, channel: Channel | None = None) -> None:
        self.calls: list[tuple[str, dict]] = []
        self.guild = guild or Guild()
        self.user = SimpleNamespace(id=user, mention=f"<@{user}>")
        self.channel = channel or Channel()
        self.response = SimpleNamespace(defer=self._defer, edit_message=self._edit)
        self.followup = SimpleNamespace(send=self._send)

    async def _defer(self, **kwargs) -> None:
        self.calls.append(("defer", kwargs))

    async def _edit(self, **kwargs) -> None:
        self.calls.append(("edit", kwargs))

    async def _send(self, content: str | None = None, **kwargs):
        self.calls.append(("send", {"content": content, **kwargs}))
        return SimpleNamespace()


async def leaderboard(session_factory, guild: Guild | None = None, now: datetime = NOW) -> list[dict]:
    """What `/trade leaderboard` answered, having checked that only the caller sees it."""
    interaction = Interaction(guild)
    await LeaderboardCommand(session_factory, FixedClock(now)).run(interaction)
    (first, deferred), *sent = interaction.calls
    assert (first, deferred) == ("defer", {"ephemeral": True, "thinking": True})
    assert sent and all(kind == "send" and message["ephemeral"] is True for kind, message in sent)
    return [message for _, message in sent]


async def board(session_factory, guild: Guild | None = None, now: datetime = NOW) -> list[str]:
    """The lines of a Leaderboard that fits one message."""
    (answer,) = await leaderboard(session_factory, guild, now)
    return answer["content"].split("\n")


async def views(session_factory) -> list[tuple]:
    async with session_factory() as session:
        rows = await session.scalars(select(PaperViewRow).order_by(PaperViewRow.id))
        return [(r.discord_user_id, r.viewed_at, r.view) for r in rows]


async def test_players_are_ranked_by_account_value_with_their_return_and_vs_spy(session_factory):
    await two_players(session_factory)

    assert await board(session_factory) == [
        "**Leaderboard** (as of 2:15 PM ET)",
        "```",
        "1  Sam   $11,840  +18.4%  vs SPY +6.1",
        "2  Alex  $11,200  +12.0%  vs SPY +9.5",
        "```",
    ]
    assert await views(session_factory) == [(KIM, NOW, "leaderboard")]


async def test_an_account_is_valued_as_positions_values_it(session_factory):
    await closed(session_factory, THURSDAY, OLD=7.0, SPY=1000.0)
    await polled(session_factory, MARK - timedelta(minutes=15), NVDA=190.0, SPY=SPY_NOW)
    await filled(session_factory, SAM, "NVDA", 10, "182.40", spy=SAM_SPY)
    await filled(session_factory, SAM, "OLD", 3, "5", at=datetime(2026, 7, 1, 14, 30, tzinfo=UTC))
    # Newer than every stored price, so it values the holding.
    await filled(session_factory, SAM, "NVDA", 4, "195", side=TradeSide.SELL, at=MARK + timedelta(minutes=2))
    interaction = Interaction(user=SAM)
    await PositionsCommand(session_factory, FixedClock(NOW)).run(interaction)
    value = interaction.calls[-1][1]["embed"].description.split("\n")[0]

    row = (await board(session_factory))[2]

    assert value == "Account value **$10,132.00** (+1.3%)"
    assert "$10,132  +1.3%" in row


async def test_cash_set_aside_for_a_waiting_buy_stays_in_the_account_value(session_factory):
    await two_players(session_factory)
    async with session_factory() as session:
        repo = PaperTradeRepository(session)
        request_id = await repo.request(SAM, "AAPL", TradeSide.BUY, 5, NOW)
        assert await repo.accept_waiting(request_id, NOW + timedelta(days=1), 5, Decimal("1100"))
        await session.commit()
    interaction = Interaction(user=SAM)
    await PositionsCommand(session_factory, FixedClock(NOW)).run(interaction)
    summary = next(message["embed"] for _, message in interaction.calls if "embed" in message).description

    row = (await board(session_factory))[2]

    assert summary.startswith("Account value **$11,840.00** (+18.4%)\n")
    assert "Set aside for waiting buys $1,100.00" in summary
    assert row == "1  Sam   $11,840  +18.4%  vs SPY +6.1"


async def test_after_the_bars_the_close_is_used_and_an_older_price_says_so(session_factory):
    await filled(session_factory, SAM, "NVDA", 10, "100", spy="600", at=datetime(2026, 7, 1, 14, 30, tzinfo=UTC))
    await filled(session_factory, ALEX, "HALT", 10, "100", spy="600", at=datetime(2026, 7, 1, 14, 30, tzinfo=UTC))
    await closed(session_factory, THURSDAY, HALT=110.0)
    await polled(session_factory, MARK, NVDA=999.0, SPY=999.0)
    await closed(session_factory, MONDAY, NVDA=200.0, SPY=630.0)

    assert await board(session_factory) == [
        "**Leaderboard** (as of close of Mon Jul 6)",
        "```",
        "1  Sam   $11,000  +10.0%  vs SPY +5.0",
        "2  Alex  $10,100   +1.0%  vs SPY -4.0",
        "   old price: close of Thu Jul 2",
        "```",
    ]


async def test_a_reading_from_an_earlier_day_is_dated(session_factory):
    await two_players(session_factory)

    (title, *_) = await board(session_factory, now=NOW + timedelta(days=1))

    assert title == "**Leaderboard** (as of Mon Jul 6, 2:15 PM ET)"


async def test_an_old_price_of_spy_says_so(session_factory):
    await filled(session_factory, SAM, "NVDA", 10, "100", spy="600", at=datetime(2026, 7, 1, 14, 30, tzinfo=UTC))
    await closed(session_factory, THURSDAY, SPY=630.0)
    await polled(session_factory, MARK, NVDA=200.0)

    lines = await board(session_factory)

    assert lines[1:4] == [
        "SPY's price is old: close of Thu Jul 2",
        "```",
        "1  Sam  $11,000  +10.0%  vs SPY +5.0",
    ]


async def test_a_missing_spy_price_is_said_and_the_player_still_shown(session_factory):
    await filled(session_factory, SAM, "NVDA", 10, "100", spy="600")
    await filled(session_factory, ALEX, "NVDA", 5, "100")
    await polled(session_factory, MARK, NVDA=200.0)

    assert (await board(session_factory))[2:-1] == [
        "1  Sam   $11,000  +10.0%  vs SPY no price",
        "2  Alex  $10,500   +5.0%  vs SPY no price",
    ]


async def test_equal_accounts_are_ordered_by_name_whoever_traded_first(session_factory):
    for player in (SAM, KIM, ALEX):
        await filled(session_factory, player, "NVDA", 10, "100", spy="600")
    await polled(session_factory, MARK, NVDA=100.0, SPY=600.0)

    rows = (await board(session_factory))[2:-1]

    assert [row.split()[:2] for row in rows] == [["1", "Alex"], ["2", "Kim"], ["3", "Sam"]]


async def test_a_hair_behind_is_not_shown_as_minus_zero(session_factory):
    await filled(session_factory, SAM, "NVDA", 10, "100", spy="600")
    await polled(session_factory, MARK, NVDA=99.996, SPY=600.06)

    assert (await board(session_factory))[2] == "1  Sam  $9,999  +0.0%  vs SPY +0.0"


async def test_members_who_left_the_server_are_not_shown(session_factory):
    await two_players(session_factory)

    lines = await board(session_factory, Guild({ALEX: "Alex"}))

    assert lines[2:-1] == ["1  Alex  $11,200  +12.0%  vs SPY +9.5"]


async def test_a_name_cannot_break_the_table(session_factory):
    await two_players(session_factory)

    lines = await board(session_factory, Guild({SAM: "```@everyone and friends", ALEX: "\u202eAlex"}))

    assert lines[2:-1] == [
        "1  '''@every...  $11,840  +18.4%  vs SPY +6.1",
        "2  Alex          $11,200  +12.0%  vs SPY +9.5",
    ]
    assert lines.count("```") == 2


async def test_with_nobody_to_rank_it_says_how_to_get_on_it(session_factory):
    await filled(session_factory, SAM, "NVDA", 10, "100", spy="600")

    (answer,) = await leaderboard(session_factory, Guild({}))

    assert answer["content"] == NOBODY and "view" not in answer
    assert await views(session_factory) == [(KIM, NOW, "leaderboard")]


async def test_a_member_list_discord_will_not_give_is_a_failed_read(session_factory):
    await two_players(session_factory)
    guild = Guild()
    guild.fails = True

    (answer,) = await leaderboard(session_factory, guild)

    assert answer["content"] == LEADERBOARD_READ_FAILED
    assert await views(session_factory) == []


async def test_an_answer_that_cannot_be_sent_is_not_called_a_read_failure(session_factory):
    await two_players(session_factory)

    class Refusing(Interaction):
        async def _send(self, content: str | None = None, **kwargs):
            if "view" in kwargs:
                raise discord.DiscordServerError(SimpleNamespace(status=502, reason="Bad Gateway"), "")
            return await super()._send(content, **kwargs)

    interaction = Refusing()
    await LeaderboardCommand(session_factory, FixedClock(NOW)).run(interaction)

    assert interaction.calls[-1] == ("send", {"content": LEADERBOARD_SHOW_FAILED, "ephemeral": True})


async def tap(view: discord.ui.View, interaction: Interaction) -> None:
    (button,) = view.children
    assert button.label == "Share"
    await button.callback(interaction)


async def test_share_posts_what_the_member_is_looking_at_once_and_pings_nobody(session_factory):
    await two_players(session_factory)
    (answer,) = await leaderboard(session_factory)
    await polled(session_factory, MARK + timedelta(minutes=15), NVDA=999.0)  # a rebuild would show this
    channel = Channel()
    first, second = Interaction(channel=channel), Interaction(channel=channel)

    await asyncio.gather(tap(answer["view"], first), tap(answer["view"], second))

    (post,) = channel.posts
    assert post["content"] == f"Shared by <@3>\n{answer['content']}" and post["silent"] is True
    mentions = post["allowed_mentions"]
    assert (mentions.everyone, mentions.users, mentions.roles, mentions.replied_user) == (False,) * 4
    assert first.calls == [("edit", {"view": None})]
    assert len(await views(session_factory)) == 1


async def many_players(session_factory) -> Guild:
    names = {player: f"Player{player:02}xxxx" for player in range(100, 141)}
    for player in names:
        await filled(session_factory, player, "OLD", 1, "10", spy="600", at=datetime(2026, 7, 1, 14, 30, tzinfo=UTC))
    await closed(session_factory, THURSDAY, OLD=10.0, SPY=600.0)
    await polled(session_factory, MARK)
    return Guild(names)


async def test_more_players_than_a_message_takes_are_all_shown_and_shared(session_factory):
    guild = await many_players(session_factory)

    sent = await leaderboard(session_factory, guild)
    channel = Channel()
    await tap(sent[-1]["view"], Interaction(channel=channel))

    assert all("view" not in message for message in sent[:-1])
    rows = [line for message in sent for line in message["content"].split("\n") if "vs SPY" in line]
    assert [int(row.split()[0]) for row in rows] == list(range(1, 42))
    assert len(sent) == 3 and all(message["content"].count("```") == 2 for message in sent)
    assert all(len(post["content"]) <= 2000 for post in channel.posts)
    assert [post["content"] for post in channel.posts] == [
        f"Shared by <@3>\n{sent[0]['content']}",
        sent[1]["content"],
        sent[2]["content"],
    ]


async def test_a_share_that_fails_says_whether_any_of_it_posted(session_factory):
    guild = await many_players(session_factory)
    for takes, said in ((0, LEADERBOARD_SHARE_FAILED), (1, LEADERBOARD_SHARED_IN_PART)):
        sent = await leaderboard(session_factory, guild)
        tapped = Interaction()
        tapped.channel.takes = takes

        await tap(sent[-1]["view"], tapped)

        assert tapped.calls[-1] == ("send", {"content": said, "ephemeral": True})


async def test_leaderboard_is_a_trade_subcommand_for_every_member(session_factory):
    await two_players(session_factory)
    tree = app_commands.CommandTree(discord.Client(intents=discord.Intents.default()))
    register_commands(
        tree,
        flow=SchwabAuthFlow(session_factory),
        pings=PingRoles(session_factory),
        reports=ReportCommand(session_factory, FixedClock(NOW), new_counters(), calendar=ExchangeCalendar()),
        trades=TradeCommand(session_factory, FixedClock(NOW)),
        channels=ChannelSettings(session_factory, FixedClock(NOW)),
        posting=PostingSettings(session_factory),
        overview=SetupOverview(session_factory, FixedClock(NOW), ops_webhook=None, admin_user_id=None),
        feedback=FeedbackCommand(FakeMessenger()),
        admin_user_id=None,
    )
    command = tree.get_command("trade").get_command("leaderboard")
    assert command.parameters == []

    interaction = Interaction()
    await command.callback(interaction)

    assert interaction.calls[-1][1]["content"].startswith("**Leaderboard**")


async def test_a_player_whose_only_holding_was_closed_is_ranked_with_the_cash_as_positions_shows_it(session_factory):
    await two_players(session_factory)
    async with session_factory() as session:
        await PaperTradeRepository(session).close_position(
            ClosedPosition(
                player_id=SAM,
                symbol="NVDA",
                shares=10,
                price=Decimal("250"),
                price_day=MONDAY,
                closed_at=NOW - timedelta(minutes=1),
            )
        )
        await session.commit()

    _, _, first, second, _ = await board(session_factory)

    # Sam: $1,500 gained and paid out, against SPY's 12.3% since the fill that opened the account.
    assert first.split() == ["1", "Sam", "$11,500", "+15.0%", "vs", "SPY", "+2.7"]
    assert second.split()[:3] == ["2", "Alex", "$11,200"]
    interaction = Interaction(user=SAM)
    await PositionsCommand(session_factory, FixedClock(NOW)).run(interaction)
    assert "$11,500.00" in interaction.calls[1][1]["embed"].description


async def test_spy_on_hold_counts_as_unmoved_for_an_account_opened_since(session_factory):
    await two_players(session_factory)  # Sam's account opened on the Monday
    await hold_spy(session_factory)

    lines = await board(session_factory)

    assert lines[1] == (
        "SPY is on hold, it may have split: vs SPY uses the close of Thu Jul 2, and for accounts started since "
        "then, SPY's price as each account started (10:30 AM ET)"
    )
    [sam] = [line for line in lines if "Sam" in line]
    assert sam.endswith("vs SPY +18.4")  # Sam's whole return, as SPY has not moved for Sam


async def hold_spy(session_factory) -> None:
    async with session_factory() as session:
        hold = SplitHold(symbol="SPY", day=MONDAY, price=Decimal(600), price_day=THURSDAY)
        await PaperSplitRepository(session).hold(
            hold, held_at=FILLED_AT, quoted=Decimal(300), previous_close=None, signs="price_ratio"
        )
        await session.commit()


async def test_spy_on_hold_uses_only_the_close_for_accounts_opened_before(session_factory):
    await two_players(session_factory, at=BEFORE_THE_HOLD)
    await hold_spy(session_factory)

    lines = await board(session_factory)

    assert lines[1] == "SPY is on hold, it may have split: vs SPY uses the close of Thu Jul 2"


@pytest.mark.parametrize(
    ("now", "times"),
    [
        (NOW, "10:30 AM ET to 11:30 AM ET"),
        (NOW + timedelta(days=1), "Mon Jul 6, 10:30 AM ET to Mon Jul 6, 11:30 AM ET"),
    ],
    ids=["that day", "the next day"],
)
async def test_spy_on_hold_dates_the_prices_accounts_opened_at_since(session_factory, now, times):
    await filled(session_factory, ALEX, "AAPL", 10, "100", spy=ALEX_SPY, at=FILLED_AT + timedelta(hours=1))
    await filled(session_factory, SAM, "NVDA", 10, "100", spy=SAM_SPY)
    await hold_spy(session_factory)

    lines = await board(session_factory, now=now)

    assert lines[1] == (
        f"SPY is on hold, it may have split: vs SPY uses SPY's price as each account started ({times})"
    )


async def test_a_stock_on_hold_is_ranked_at_its_last_good_price(session_factory):
    await two_players(session_factory, at=BEFORE_THE_HOLD)
    async with session_factory() as session:
        hold = SplitHold(symbol="NVDA", day=MONDAY, price=Decimal(100), price_day=THURSDAY)
        await PaperSplitRepository(session).hold(
            hold, held_at=FILLED_AT, quoted=Decimal(284), previous_close=None, signs="price_ratio"
        )
        await session.commit()

    lines = await board(session_factory)

    assert lines[2].startswith("1  Alex  $11,200")
    assert lines[3].startswith("2  Sam   $10,000")
    assert lines[4].strip() == "on hold, may have split: NVDA"
    assert not any("old price" in line for line in lines)
