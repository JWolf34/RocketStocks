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
from rs_bot.feedback import FeedbackCommand
from rs_bot.paper_render import (
    CANCEL_FAILED,
    CANCEL_PROMPT,
    NO_ACCOUNT,
    POSITIONS_READ_FAILED,
    POSITIONS_SHARE_FAILED,
    POSITIONS_SHARED_IN_PART,
    POSITIONS_SHOW_FAILED,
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
    NoticeFacts,
    NoticeKind,
    PaperFill,
    ReadingOrigin,
    SplitHold,
    SplitTrade,
    StoredDailyBar,
    TradeSide,
    TradeState,
)
from rs_persistence import (
    DailyBarRepository,
    IntradayRepository,
    PaperNoticeRepository,
    PaperSplitRepository,
    PaperTradeRepository,
    PaperViewRow,
)
from rs_sources.calendar import ExchangeCalendar

# Monday 6 July 2026; New York is four hours behind, and Friday 3 July was a holiday.
NOW = datetime(2026, 7, 6, 15, 20, tzinfo=UTC)  # 11:20 Eastern
EVENING = datetime(2026, 7, 7, 0, 30, tzinfo=UTC)  # Monday 20:30 Eastern, after the bars
THURSDAY = date(2026, 7, 2)
MONDAY = date(2026, 7, 6)
FILLED_AT = datetime(2026, 7, 6, 14, 30, tzinfo=UTC)  # 10:30 Eastern
BEFORE_THE_HOLD = datetime(2026, 7, 2, 14, 30, tzinfo=UTC)  # Thursday, the session before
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

    assert answer["content"] == POSITIONS_READ_FAILED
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
    assert "could not record an opening of the positions" in caplog.text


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

    assert tapped.calls[-1] == ("send", {"content": POSITIONS_SHARE_FAILED, "ephemeral": True})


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

    assert interaction.calls[-1] == ("send", {"content": POSITIONS_SHOW_FAILED, "ephemeral": True})
    assert await views(session_factory) == [(PLAYER, NOW, "positions")]


async def test_a_share_that_stops_partway_says_only_part_was_shared(session_factory):
    for number in range(21):
        await filled(session_factory, f"A{number:02}", 1, "10")
    _, view = await shared(session_factory)
    tapped = Interaction()
    tapped.channel.takes = 1

    await tap(view, tapped)

    assert len(tapped.channel.posts) == 1
    assert tapped.calls[-1] == ("send", {"content": POSITIONS_SHARED_IN_PART, "ephemeral": True})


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
        reports=ReportCommand(session_factory, FixedClock(NOW), new_counters(), calendar=ExchangeCalendar()),
        trades=TradeCommand(session_factory, FixedClock(NOW)),
        channels=ChannelSettings(session_factory, FixedClock(NOW)),
        posting=PostingSettings(session_factory),
        overview=SetupOverview(session_factory, FixedClock(NOW), ops_webhook=None, admin_user_id=None),
        feedback=FeedbackCommand(FakeMessenger()),
        admin_user_id=None,
    )
    command = tree.get_command("trade").get_command("positions")
    assert command.parameters == []

    interaction = Interaction()
    await command.callback(interaction)

    assert interaction.calls[-1][1]["embed"].title == "Positions"


# --- waiting trades and changes ----------------------------------------------

OPENS = datetime(2026, 7, 7, 13, 30, tzinfo=UTC)


async def waits(
    session_factory,
    symbol: str,
    shares: int,
    set_aside: str | None = None,
    *,
    side: TradeSide = TradeSide.BUY,
    player: int = PLAYER,
) -> int:
    async with session_factory() as session:
        repo = PaperTradeRepository(session)
        request_id = await repo.request(player, symbol, side, shares, NOW)
        cash = None if set_aside is None else Decimal(set_aside)
        assert await repo.accept_waiting(request_id, OPENS, shares, cash)
        await session.commit()
    return request_id


async def noticed(session_factory, kind: NoticeKind, symbol: str, at: datetime, **facts) -> None:
    async with session_factory() as session:
        await PaperNoticeRepository(session).add(PLAYER, kind, symbol, at, NoticeFacts(**facts))
        await session.commit()


async def state(session_factory, request_id: int) -> TradeState:
    async with session_factory() as session:
        return (await PaperTradeRepository(session).get(request_id)).state


async def choose(view: discord.ui.View, request_id: int, user: int = PLAYER) -> str:
    """Pick a trade in the cancel menu and return the private answer."""
    (menu,) = view.children
    menu._values = [str(request_id)]
    interaction = Interaction(user)
    await menu.callback(interaction)
    assert interaction.calls[0] == ("defer", {})
    ((kind, sent),) = interaction.calls[1:]
    assert kind == "send" and sent["ephemeral"] is True
    return sent["content"]


async def test_waiting_trades_are_listed_with_the_cash_set_aside_and_a_menu_to_cancel(session_factory):
    buy = await waits(session_factory, "NVDA", 10, "1824")
    await waits(session_factory, "AAPL", 2, side=TradeSide.SELL)
    await waits(session_factory, "OTHER", 1, "1", player=8)

    account, waiting, menu = await positions(session_factory)

    assert account["embed"].description.split("\n") == [
        "Account value **$10,000.00** (+0.0%)",
        "Cash $10,000.00",
        "Set aside for waiting buys $1,824.00, leaving $8,176.00 free",
        "You hold no stocks.",
    ]
    assert waiting["embed"].title == "Waiting trades"
    assert waiting["embed"].description.split("\n") == [
        f"Buy of 10 NVDA · $1,824.00 set aside · for the open {stamp(OPENS)}",
        f"Sell of 2 AAPL · 2 shares set aside · for the open {stamp(OPENS)}",
    ]
    assert menu["content"] == CANCEL_PROMPT
    (select_,) = menu["view"].children
    assert [o.label for o in select_.options] == ["Cancel buy of 10 NVDA", "Cancel sell of 2 AAPL"]
    assert select_.options[0].value == str(buy)


async def test_cancelling_a_waiting_trade_has_one_clear_result(session_factory):
    buy = await waits(session_factory, "NVDA", 10, "1824")
    sent = await positions(session_factory)
    view = sent[-1]["view"]

    assert await choose(view, buy, user=8) == CANCEL_FAILED  # another member's
    assert await state(session_factory, buy) is TradeState.WAITING
    assert await choose(view, buy) == "Cancelled your waiting buy of 10 NVDA. It will not fill."
    assert await state(session_factory, buy) is TradeState.CANCELLED
    assert await choose(view, buy) == "Your waiting buy of 10 NVDA was already cancelled."


async def test_a_cancel_that_arrives_after_the_fill_says_it_filled(session_factory):
    buy = await waits(session_factory, "NVDA", 10, "1824")
    view = (await positions(session_factory))[-1]["view"]
    async with session_factory() as session:
        assert await PaperTradeRepository(session).fill(
            PaperFill(
                request_id=buy,
                player_id=PLAYER,
                symbol="NVDA",
                side=TradeSide.BUY,
                shares=10,
                price=Decimal("183"),
                traded_at=OPENS,
                filled_at=OPENS,
            )
        )
        await session.commit()

    assert await choose(view, buy) == (
        f"Too late: your waiting buy of 10 NVDA had already filled at $183.00 (as of {stamp(OPENS)})."
    )
    assert await state(session_factory, buy) is TradeState.FILLED


async def test_more_waiting_trades_than_a_menu_takes_get_more_menus(session_factory):
    for _ in range(26):
        await waits(session_factory, "NVDA", 1, "1")

    sent = await positions(session_factory)

    assert [len(menu.options) for menu in sent[-1]["view"].children] == [25, 1]
    assert [len(m["embed"].description.split("\n")) for m in sent[1:-1]] == [20, 6]


async def test_the_last_7_days_of_changes_are_listed_newest_first(session_factory):
    buy = {"side": TradeSide.BUY, "shares": 10}
    await noticed(session_factory, NoticeKind.WAITING_NO_PRICE, "OLD", NOW - timedelta(days=7, seconds=1), **buy)
    await noticed(session_factory, NoticeKind.WAITING_NO_PRICE, "NVDA", NOW - timedelta(days=7), **buy)
    await noticed(
        session_factory,
        NoticeKind.WAITING_NOT_ENOUGH_CASH,
        "NVDA",
        NOW - timedelta(days=2),
        price=Decimal("1100"),
        traded_at=NOW - timedelta(days=2),
        short_by=Decimal("1000"),
        **buy,
    )
    await noticed(
        session_factory,
        NoticeKind.WAITING_FILLED,
        "AAPL",
        NOW - timedelta(days=1),
        price=Decimal("200"),
        traded_at=NOW - timedelta(days=1),
        **buy,
    )
    await noticed(
        session_factory, NoticeKind.WAITING_NOT_ENOUGH_SHARES, "AMD", NOW, side=TradeSide.SELL, shares=1
    )

    account, changes = await positions(session_factory)

    assert changes["embed"].title == "Last 7 days"
    day, two = NOW - timedelta(days=1), NOW - timedelta(days=2)
    assert changes["embed"].description.split("\n") == [
        f"{stamp(NOW)}: Your waiting sell of 1 AMD was cancelled: you no longer hold enough AMD.",
        f"{stamp(day)}: Your waiting buy of 10 AAPL filled at $200.00, $2,000.00 total (last trade {stamp(day)}).",
        f"{stamp(two)}: Your waiting buy of 10 NVDA was cancelled: at $1,100.00 (as of {stamp(two)}) it costs $11,000.00, "
        "$1,000.00 more than you had for it.",
        f"{stamp(NOW - timedelta(days=7))}: Your waiting buy of 10 NVDA was cancelled: "
        "there was no price for NVDA before the market closed.",
    ]
    assert "view" in changes  # Share, under the last message


async def test_sharing_leaves_the_cancel_menus_in_place(session_factory):
    await waits(session_factory, "NVDA", 10, "1824")
    sent = await positions(session_factory)
    channel = Channel()

    await tap(sent[-2]["view"], Interaction(channel=channel))

    assert [post["embed"] for post in channel.posts] == [message["embed"] for message in sent[:-1]]
    assert not sent[-1]["view"].is_finished()


async def test_a_closed_position_is_cash_and_is_listed_among_the_changes(session_factory):
    await filled(session_factory, "GONE", 10, "20", at=NOW - timedelta(days=10))
    async with session_factory() as session:
        await PaperTradeRepository(session).close_position(
            ClosedPosition(
                player_id=PLAYER,
                symbol="GONE",
                shares=10,
                price=Decimal("25.50"),
                price_day=THURSDAY,
                closed_at=NOW - timedelta(days=1),
            )
        )
        await session.commit()
    await noticed(
        session_factory,
        NoticeKind.POSITION_CLOSED,
        "GONE",
        NOW - timedelta(days=1),
        shares=10,
        price=Decimal("25.50"),
        price_day=THURSDAY,
    )

    sent = await positions(session_factory)

    assert "$10,055.00" in sent[0]["embed"].description and "You hold no stocks." in sent[0]["embed"].description
    assert sent[-1]["embed"].title == "Last 7 days"
    assert (
        "GONE is no longer listed, so your 10 shares were closed at $25.50, its last stored price "
        "(close of Thu Jul 2). You received $255.00 in cash."
    ) in sent[-1]["embed"].description


async def on_hold(session_factory, symbol: str, price: str) -> None:
    async with session_factory() as session:
        hold = SplitHold(symbol=symbol, day=MONDAY, price=Decimal(price), price_day=THURSDAY)
        await PaperSplitRepository(session).hold(
            hold, held_at=FILLED_AT, quoted=Decimal(1), previous_close=None, signs="price_ratio"
        )
        await session.commit()


async def test_a_holding_on_hold_keeps_its_last_good_value_and_says_why(session_factory):
    await filled(session_factory, "AAA", 10, "20", at=BEFORE_THE_HOLD)
    await polled(session_factory, MARK, AAA=10.0)
    await on_hold(session_factory, "AAA", "22")
    await waits(session_factory, "AAA", 4, side=TradeSide.SELL)

    [summary, waiting, *_] = await positions(session_factory)

    [holding] = fields(summary).values()
    assert "Value $220.00" in holding[0]
    assert holding[-1].startswith("On hold, it may have split: it cannot be traded")
    assert "on hold, AAA may have split" in waiting["embed"].description


async def test_shares_bought_the_day_a_stock_went_on_hold_keep_their_fill_price(session_factory):
    await filled(session_factory, "AAA", 10, "20", at=BEFORE_THE_HOLD)
    await filled(session_factory, "AAA", 100, "11")  # the morning of the hold, at the new price
    await on_hold(session_factory, "AAA", "22")

    [summary, *_] = await positions(session_factory)

    [holding] = fields(summary).values()
    assert holding[0] == "Value $1,320.00"
    assert holding[-1] == (
        "On hold, it may have split: it cannot be traded. 100 shares bought after the close of Thu Jul 2 keep "
        f"their value at your fill price of $11.00 (as of {stamp(FILLED_AT)}), the rest at that close"
    )


async def test_a_loss_that_rounds_to_nothing_shows_no_minus(session_factory):
    await filled(session_factory, "AAA", 1, "1000.50")
    await polled(session_factory, MARK, AAA=1000.00)  # the account is 0.005% down
    await filled(session_factory, "BBB", 1, "2.004")
    await polled(session_factory, MARK + timedelta(seconds=1), BBB=2.00)  # a loss under half a cent

    [summary, *_] = await positions(session_factory)

    assert "(+0.0%)" in summary["embed"].description
    assert "Gain +$0.00 (" in str(fields(summary))
    assert "-0.0%)" not in summary["embed"].description and "-$0.00" not in str(fields(summary))


async def test_a_split_is_listed_among_the_changes_as_one_message(session_factory):
    await filled(session_factory, "AAA", 25, "2")
    waiting = (
        SplitTrade(side=TradeSide.BUY, shares=30, shares_after=3),
        SplitTrade(side=TradeSide.SELL, shares=5, shares_after=0),
    )
    await noticed(
        session_factory, NoticeKind.SPLIT, "AAA", FILLED_AT,
        shares=25, shares_after=2, new_shares=1, old_shares=10, cash=Decimal("10.5"), waiting=waiting,
    )

    changes = (await positions(session_factory))[-1]["embed"].description

    assert changes.endswith(
        "AAA split 1-for-10. Your 25 shares became 2 shares. You received $10.50 in cash for the part share."
        " Your waiting buy of 30 AAA is now for 3 shares."
        " Your waiting sell of 5 AAA was cancelled: no whole share is left of it."
    )
