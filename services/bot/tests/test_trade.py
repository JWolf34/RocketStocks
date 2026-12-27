"""`/trade` and the Report's Paper trade button, from the interaction to the message sent.

The database is real and the clock fixed. Ingest is a stand-in that settles the shared
request rows each time the command sleeps between looks.
"""

import asyncio
from datetime import UTC, date, datetime, timedelta
from decimal import Decimal
from types import SimpleNamespace

import discord
import pytest
from discord import app_commands
from discord.components import _component_factory
from sqlalchemy import select

from rs_bot.channels import ChannelSettings
from rs_bot.commands import register_commands
from rs_bot.counters import new_counters
from rs_bot.feedback import FeedbackCommand
from rs_bot.layout import Layout, Row, paper_trade_button
from rs_bot.paper_render import (
    BAD_SELL_SHARES,
    BAD_SHARES,
    CANCELLED,
    FAILED,
    UNKNOWN_OUTCOME,
    WAITING_CANCELLED,
)
from rs_bot.pings import PingRoles
from rs_bot.posting import PostingSettings
from rs_bot.render import Post
from rs_bot.report_command import ReportCommand
from rs_bot.report_share import ReportUses, ShareView
from rs_bot.schwab_auth import SchwabAuthFlow
from rs_bot.setup_show import SetupOverview
from rs_bot.testing import FakeMessenger, FixedClock
from rs_bot.tickers import NOT_TRACKED
from rs_bot.trade import TradeCommand, parse_shares
from rs_bot.trade_button import TradeForm
from rs_domain import (
    PaperFill,
    RefusalFacts,
    TradeRefusal,
    TradeSide,
    TradeState,
    UniverseCounts,
    UniverseListing,
    UniverseSnapshot,
)
from rs_persistence import (
    PaperTradeRepository,
    PaperTradeRequestRow,
    UniverseRepository,
)
from rs_sources.calendar import ExchangeCalendar

NOW = datetime(2026, 7, 6, 14, 42, tzinfo=UTC)  # Monday, 10:42 Eastern
PLAYER = 7


class FakeIngest:
    """Settles every open request with `outcome` on the `after`-th sleep: None fills it at
    `price`, a refusal refuses it with `facts`; "waits" lets it wait for the open; "silent"
    never answers."""

    def __init__(self, session_factory, outcome=None, *, after: int = 1, **facts) -> None:
        self._session_factory = session_factory
        self.outcome = outcome
        self.after = after
        self.facts = RefusalFacts(**facts)
        self.price = Decimal("182.4")
        self.sleeps = 0

    async def __call__(self, _seconds: float) -> None:
        self.sleeps += 1
        if self.outcome == "silent" or self.sleeps < self.after:
            return
        async with self._session_factory() as session:
            repo = PaperTradeRepository(session)
            for request in await repo.open_requests():
                if self.outcome is None:
                    await repo.fill(
                        PaperFill(
                            request_id=request.id,
                            player_id=request.player_id,
                            symbol=request.symbol,
                            side=request.side,
                            shares=request.shares or 12,
                            price=self.price,
                            traded_at=NOW - timedelta(seconds=3),
                            filled_at=NOW,
                        )
                    )
                elif self.outcome == "waits":
                    opens = NOW + timedelta(days=1)
                    await repo.accept_waiting(request.id, opens, request.shares or 12, Decimal("1824"))
                else:
                    await repo.refuse(request.id, self.outcome, self.facts, NOW)
            await session.commit()


class Interaction:
    def __init__(self) -> None:
        self.calls: list[tuple[str, dict]] = []
        self.user = SimpleNamespace(id=PLAYER)
        self.response = SimpleNamespace(defer=self._defer)
        self.followup = SimpleNamespace(send=self._send)

    async def _defer(self, **kwargs) -> None:
        self.calls.append(("defer", kwargs))

    async def _send(self, content: str, **kwargs) -> None:
        self.calls.append(("send", {"content": content, **kwargs}))


def command(session_factory, ingest: FakeIngest) -> TradeCommand:
    return TradeCommand(session_factory, FixedClock(NOW), sleep=ingest)


async def trade(
    session_factory,
    ingest: FakeIngest,
    side: TradeSide = TradeSide.BUY,
    ticker: str = "NVDA",
    shares: str = "10",
) -> str:
    """What the member was told, having checked that only they see it."""
    interaction = Interaction()
    await command(session_factory, ingest).run(interaction, side, ticker, shares)
    return told(interaction)


def told(interaction: Interaction) -> str:
    """What the member was told, having checked that only they see it."""
    (first, deferred), (second, sent) = interaction.calls
    assert (first, deferred) == ("defer", {"ephemeral": True, "thinking": True})
    assert second == "send" and sent["ephemeral"] is True
    return sent["content"]


async def requests(session_factory) -> list[tuple]:
    async with session_factory() as session:
        rows = await session.scalars(select(PaperTradeRequestRow).order_by(PaperTradeRequestRow.id))
        return [(r.player_id, r.symbol, r.side, r.shares, r.state, r.requested_at) for r in rows]


async def test_a_filled_buy_answers_with_shares_price_total_and_time(session_factory):
    text = await trade(session_factory, FakeIngest(session_factory), ticker=" $nvda ")

    assert text == "Bought 10 NVDA at $182.40, $1,824.00 total (last trade 10:41 AM ET)."
    assert await requests(session_factory) == [(PLAYER, "NVDA", "buy", 10, TradeState.FILLED, NOW)]


@pytest.mark.parametrize(("typed", "stored", "sold"), [("3", 3, "3"), (" All ", None, "12")])
async def test_a_filled_sell(session_factory, typed, stored, sold):
    text = await trade(session_factory, FakeIngest(session_factory), TradeSide.SELL, "brk/b", typed)

    assert text.startswith(f"Sold {sold} BRK.B at $182.40, ")
    assert (await requests(session_factory))[0][1:4] == ("BRK.B", "sell", stored)


@pytest.mark.parametrize(
    ("refusal", "facts", "text"),
    [
        (
            TradeRefusal.NOT_ENOUGH_CASH,
            {"cost": Decimal("5000"), "cash": Decimal("1000"), "set_aside": Decimal("4000")},
            "Not enough cash: that costs $5,000.00 and you have $1,000.00 free ($4,000.00 is set aside for waiting",
        ),
        (
            TradeRefusal.NOT_ENOUGH_SHARES,
            {"shares_held": 10, "shares_set_aside": 4},
            "Not enough shares: you have 10 shares of NVDA, 4 of them set aside for a waiting sell.",
        ),
        (TradeRefusal.NO_STORED_PRICE, {}, "There is no stored price for NVDA yet"),
        (TradeRefusal.UNKNOWN_STOCK, {}, NOT_TRACKED),
        (
            TradeRefusal.NOT_ENOUGH_CASH,
            {"cost": Decimal("11000"), "cash": Decimal("9795.5")},
            "Not enough cash: that costs $11,000.00 and you have $9,795.50.",
        ),
        (
            TradeRefusal.NOT_ENOUGH_CASH,
            {"cost": Decimal("10000.004"), "cash": Decimal("10000")},
            "Not enough cash: that costs $10,000.01 and you have $10,000.00.",
        ),
        (
            TradeRefusal.NOT_ENOUGH_CASH,
            {"cost": Decimal("5"), "cash": Decimal("0")},
            "Not enough cash: that costs $5.00 and you have $0.00.",
        ),
        (
            TradeRefusal.NOT_ENOUGH_CASH,
            {"cost": Decimal("5"), "cash": Decimal("1"), "price_day": date(2026, 7, 2)},
            "Not enough cash: that costs $5.00 (close of Thu Jul 2) and you have $1.00.",
        ),
        (
            TradeRefusal.NOT_ENOUGH_CASH,
            {"cost": Decimal("5"), "cash": Decimal("1"), "price_day": date(2026, 7, 6), "traded_at": NOW},
            f"Not enough cash: that costs $5.00 (as of <t:{int(NOW.timestamp())}:f> "
            f"(<t:{int(NOW.timestamp())}:R>)) and you have $1.00.",
        ),
        (TradeRefusal.NOT_ENOUGH_SHARES, {"shares_held": 1}, "Not enough shares: you have 1 share of NVDA."),
        (TradeRefusal.NOT_ENOUGH_SHARES, {"shares_held": 0}, "You hold no NVDA."),
        (TradeRefusal.NO_QUOTE, {}, "Schwab has no quote for NVDA"),
        (TradeRefusal.STALE_PRICE, {"traded_at": NOW}, "NVDA has not traded in the last 15 minutes"),
        (TradeRefusal.STALE_PRICE, {}, "NVDA has not traded in the last 15 minutes"),
        (TradeRefusal.NOT_TRADED_TODAY, {}, "NVDA has not traded since the market opened"),
        (TradeRefusal.SCHWAB_FAILING, {}, "Schwab did not give a usable quote"),
        (TradeRefusal.ON_HOLD, {}, "NVDA is on hold: its price looks like it may reflect a stock split"),
        (TradeRefusal.SCHWAB_SIGNED_OUT, {}, "Schwab is signed out"),
    ],
)
async def test_a_refusal_says_why(session_factory, refusal, facts, text):
    answer = await trade(session_factory, FakeIngest(session_factory, refusal, **facts))

    assert answer.startswith(text)


@pytest.mark.parametrize("typed", ["0", "-1", "1.5", "ten", "1,000", "", "9" * 13, "all"])
async def test_a_buy_of_no_whole_number_of_shares_is_refused_and_not_stored(session_factory, typed):
    ingest = FakeIngest(session_factory)

    assert await trade(session_factory, ingest, shares=typed) == BAD_SHARES
    assert await requests(session_factory) == [] and ingest.sleeps == 0


async def test_a_bad_sell_count_says_all_is_allowed(session_factory):
    answer = await trade(session_factory, FakeIngest(session_factory), TradeSide.SELL, shares="half")

    assert answer == BAD_SELL_SHARES


def test_a_share_count_is_read_as_typed():
    assert (parse_shares(" 007 "), parse_shares("000"), parse_shares("١٢")) == (7, None, None)


@pytest.mark.parametrize(
    ("side", "set_aside", "price_day", "held"),
    [
        # A trade stored without its price's time.
        (TradeSide.BUY, Decimal("1824"), None, "$1,824.00 set aside at the last stored price, $182.40 a share."),
        (
            TradeSide.BUY,
            Decimal("1824"),
            date(2026, 7, 6),
            "$1,824.00 set aside at the last stored price, $182.40 a share (close of Mon Jul 6).",
        ),
        (TradeSide.SELL, None, None, "10 shares set aside, and you can spend the proceeds once it fills."),
    ],
)
async def test_a_trade_that_waits_says_when_it_fills_and_what_is_set_aside(
    session_factory, side, set_aside, price_day, held
):
    opens = datetime(2026, 7, 7, 13, 30, tzinfo=UTC)

    async def waits(_seconds: float) -> None:
        async with session_factory() as session:
            repo = PaperTradeRepository(session)
            for request in await repo.open_requests():
                await repo.accept_waiting(request.id, opens, 10, set_aside, price_day=price_day)
            await session.commit()

    interaction = Interaction()
    await TradeCommand(session_factory, FixedClock(NOW), sleep=waits).run(interaction, side, "NVDA", "10")

    stamp = f"<t:{int(opens.timestamp())}:f> (<t:{int(opens.timestamp())}:R>)"
    assert interaction.calls[-1][1] == {
        "content": f"The market is closed, so your {side.value} of 10 NVDA is waiting. "
        f"It fills at the next open, {stamp}.\n{held} See or cancel it with `/trade positions`.",
        "ephemeral": True,
    }


async def test_a_trade_cancelled_after_it_began_to_wait_is_not_called_unsettled(session_factory):
    async def waits_then_is_cancelled(_seconds: float) -> None:
        async with session_factory() as session:
            repo = PaperTradeRepository(session)
            for request in await repo.open_requests():
                await repo.accept_waiting(request.id, NOW, 10, Decimal("1"))
                await repo.cancel_waiting(request.id, NOW)
            await session.commit()

    interaction = Interaction()
    await TradeCommand(session_factory, FixedClock(NOW), sleep=waits_then_is_cancelled).run(
        interaction, TradeSide.BUY, "NVDA", "10"
    )

    assert interaction.calls[-1][1]["content"] == WAITING_CANCELLED


async def test_a_request_not_settled_within_a_minute_is_cancelled(session_factory):
    ingest = FakeIngest(session_factory, "silent")

    assert await trade(session_factory, ingest) == CANCELLED
    assert ingest.sleeps == 60
    assert [row[4] for row in await requests(session_factory)] == [TradeState.CANCELLED]
    async with session_factory() as session:
        assert await PaperTradeRepository(session).open_requests() == []  # nothing left to fill


async def test_a_fill_at_the_last_moment_is_reported_as_a_fill(session_factory):
    ingest = FakeIngest(session_factory, after=60)

    assert (await trade(session_factory, ingest)).startswith("Bought 10 NVDA")


async def test_a_database_that_cannot_store_the_request_says_so(session_factory):
    def broken():
        raise ConnectionError("database down")

    assert await trade(broken, FakeIngest(session_factory)) == FAILED


async def test_a_lost_database_after_the_request_does_not_claim_an_outcome(session_factory):
    async def lose(_seconds: float) -> None:
        raise ConnectionError("database down")

    interaction = Interaction()
    await TradeCommand(session_factory, FixedClock(NOW), sleep=lose).run(
        interaction, TradeSide.BUY, "NVDA", "1"
    )

    assert interaction.calls[-1][1]["content"] == UNKNOWN_OUTCOME


async def test_trade_is_a_server_command_with_the_ticker_search_of_report(session_factory):
    async with session_factory() as session:
        await UniverseRepository(session).save(
            UniverseSnapshot(
                snapshot_date=NOW.date(),
                as_of=NOW,
                counts=UniverseCounts(nasdaq_listed=1, other_listed=0, options_symbols=0, cboe_symbols=0),
                optionable_carried=False,
                listings=(
                    UniverseListing(
                        symbol="NVDA",
                        security_name="NVIDIA Corporation",
                        exchange="Q",
                        etf=False,
                        financial_status="N",
                        cqs_symbol=None,
                        nasdaq_symbol=None,
                        optionable=True,
                    ),
                ),
            )
        )
        await session.commit()
    reports = ReportCommand(session_factory, FixedClock(NOW), new_counters(), calendar=ExchangeCalendar())
    tree = registered(session_factory, FakeIngest(session_factory))

    group = tree.get_command("trade")
    assert group.guild_only and group.default_permissions is None  # every member
    assert sorted(c.name for c in group.commands) == ["buy", "leaderboard", "positions", "sell"]
    for name in ("buy", "sell"):
        sub = group.get_command(name)
        assert [p.name for p in sub.parameters] == ["ticker", "shares"]
        assert sub.get_parameter("ticker").autocomplete

    interaction = Interaction()
    await group.get_command("buy").callback(interaction, "nvda", "2")
    assert interaction.calls[-1][1]["content"].startswith("Bought 2 NVDA")
    trades = command(session_factory, FakeIngest(session_factory))
    suggested = await trades.suggest("nvi")
    assert [c.value for c in suggested] == ["NVDA"]
    assert suggested == await reports.suggest("nvi")


def registered(session_factory, ingest: FakeIngest) -> app_commands.CommandTree:
    """A bot as start-up leaves it, having posted nothing."""
    tree = app_commands.CommandTree(discord.Client(intents=discord.Intents.default()))
    register_commands(
        tree,
        flow=SchwabAuthFlow(session_factory),
        pings=PingRoles(session_factory),
        reports=ReportCommand(session_factory, FixedClock(NOW), new_counters(), calendar=ExchangeCalendar()),
        trades=command(session_factory, ingest),
        channels=ChannelSettings(session_factory, FixedClock(NOW)),
        posting=PostingSettings(session_factory),
        overview=SetupOverview(session_factory, FixedClock(NOW), ops_webhook=None, admin_user_id=None),
        feedback=FeedbackCommand(FakeMessenger()),
        admin_user_id=None,
    )
    return tree


def report_post(symbol: str = "NVDA") -> Post:
    layout = Layout(
        header=f"**{symbol}** Report",
        panel=f"**{symbol}**",
        colour=discord.Colour.light_grey(),
        note="note",
        rows=(Row("Popularity", "finding", "text"),),
        as_of=("Report as of now",),
        marker=None,
        paper_trade=symbol,
    )
    return Post(layout=layout)


def posted(symbol: str = "NVDA") -> discord.ui.LayoutView:
    """A Report as it was sent."""
    return report_post(symbol).message()["view"]


def posted_before(symbol: str = "NVDA") -> discord.ui.View:
    """The button under a Report posted as an embed."""
    view = discord.ui.View(timeout=None)
    view.add_item(paper_trade_button(symbol))
    view.stop()
    return view


async def press(
    client: discord.Client, view: discord.ui.View | discord.ui.LayoutView, member: int = PLAYER
) -> TradeForm:
    """Press Paper trade on a message showing `view`, as Discord's gateway reports it, and
    return the form that opened."""
    (button,) = [b for b in view.walk_children() if isinstance(b, discord.ui.Button) and b.label == "Paper trade"]
    forms: list[TradeForm] = []

    async def send_modal(form: TradeForm) -> None:
        forms.append(form)

    message = SimpleNamespace(
        id=1234,
        flags=discord.MessageFlags(components_v2=view.has_components_v2()),
        # As discord.py reads a message back: a component it does not know, the rows, is dropped.
        components=[part for sent in view.to_components() if (part := _component_factory(sent, None)) is not None],
    )
    interaction = SimpleNamespace(
        user=SimpleNamespace(id=member),
        message=message,
        data={"custom_id": button.custom_id, "component_type": 2},
        response=SimpleNamespace(send_modal=send_modal),
    )
    running = asyncio.all_tasks()
    client._connection._view_store.dispatch_view(2, button.custom_id, interaction)
    await asyncio.gather(*(asyncio.all_tasks() - running))
    (form,) = forms
    return form


async def submit(form: TradeForm, side: TradeSide, shares: str, member: int = PLAYER) -> str:
    """What the member was told after sending the form, having checked that only they see it."""
    interaction = Interaction()
    interaction.user = SimpleNamespace(id=member)
    interaction._state = interaction.guild = interaction.guild_id = None  # for resolved values; a form has none
    filled_in = [
        {"type": 18, "component": {"type": form.side.type.value, "custom_id": form.side.custom_id, "value": side}},
        {"type": 18, "component": {"type": 4, "custom_id": form.shares.custom_id, "value": shares}},
    ]
    await form._dispatch_submit(interaction, filled_in, {})
    return told(interaction)


async def test_the_form_names_the_stock_and_suggests_nothing(session_factory):
    client = registered(session_factory, FakeIngest(session_factory)).client

    form = await press(client, posted("BRK.B"))

    assert form.title == "Paper trade BRK.B"
    side, shares = form.to_components()
    assert (side["label"], shares["label"]) == ("Buy or sell", "Number of shares")
    options = side["component"]["options"]
    assert [option["label"] for option in options] == ["Buy", "Sell"]
    assert not any(option.get("default") for option in options)
    assert not shares["component"].get("value") and not shares["component"].get("placeholder")


@pytest.mark.parametrize("sent", [posted, posted_before])
async def test_a_press_after_a_restart_by_any_member_trades_as_the_command_does(session_factory, sent):
    client = registered(session_factory, FakeIngest(session_factory)).client

    form = await press(client, sent(), member=99)
    answer = await submit(form, TradeSide.BUY, "10", member=99)

    assert answer == "Bought 10 NVDA at $182.40, $1,824.00 total (last trade 10:41 AM ET)."
    assert await requests(session_factory) == [(99, "NVDA", "buy", 10, TradeState.FILLED, NOW)]


async def test_the_button_works_any_number_of_times_and_a_sell_takes_all(session_factory):
    client = registered(session_factory, FakeIngest(session_factory)).client
    view = posted()

    await submit(await press(client, view), TradeSide.BUY, "2")
    answer = await submit(await press(client, view), TradeSide.SELL, " All ")

    assert answer.startswith("Sold 12 NVDA")
    assert [row[2:4] for row in await requests(session_factory)] == [("buy", 2), ("sell", None)]


async def test_the_button_outlives_the_share_button_beside_it(session_factory):
    client = registered(session_factory, FakeIngest(session_factory)).client
    view = ShareView(report_post(), ReportUses(session_factory))
    client._connection.store_view(view, 1234)  # as sending the private answer does

    view.stop()  # as Share being used, or expiring, does

    assert (await press(client, posted())).title == "Paper trade NVDA"


async def test_the_form_sent_while_the_market_is_closed_leaves_a_waiting_trade(session_factory):
    client = registered(session_factory, FakeIngest(session_factory, "waits")).client

    answer = await submit(await press(client, posted()), TradeSide.BUY, "10")

    assert answer.startswith("The market is closed, so your buy of 10 NVDA is waiting.")
    assert [row[4] for row in await requests(session_factory)] == [TradeState.WAITING]


@pytest.mark.parametrize("shares", ["all", "1.5"])
async def test_the_form_refuses_what_the_command_refuses(session_factory, shares):
    client = registered(session_factory, FakeIngest(session_factory)).client

    assert await submit(await press(client, posted()), TradeSide.BUY, shares) == BAD_SHARES
    assert await requests(session_factory) == []


async def test_a_stock_that_has_left_the_universe_is_answered_as_the_command_answers(session_factory):
    client = registered(session_factory, FakeIngest(session_factory, TradeRefusal.UNKNOWN_STOCK)).client

    form = await press(client, posted("GONE"))

    assert await submit(form, TradeSide.BUY, "1") == NOT_TRACKED
    assert (await requests(session_factory))[0][1] == "GONE"
