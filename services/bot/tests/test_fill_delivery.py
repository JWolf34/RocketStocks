"""The delivery of fills: stored fills to the lines posted in the paper trading channel.

The database is real and the clock fixed; Discord is faked at the `FillSender` seam, except
where the real sender is checked against a stand-in client.
"""

import asyncio
from collections.abc import Collection
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from types import SimpleNamespace

import discord
import psycopg
import pytest
from sqlalchemy import select

from rs_bot.counters import new_counters
from rs_bot.fill_delivery import DiscordFillSender, FillDelivery
from rs_bot.testing import FixedClock
from rs_domain import PaperFill, RefusalFacts, TradeRefusal, TradeSide
from rs_observability import HealthTracker
from rs_persistence import (
    FILL_NOTIFY_CHANNEL,
    PAPER_TRADING_CHANNEL,
    ChannelSettingRepository,
    PaperFillRow,
    PaperTradeRepository,
    psycopg_conninfo,
)

NOW = datetime(2026, 7, 6, 14, 42, tzinfo=UTC)  # 10:42 Eastern
CHANNEL = 55
NAMES = {7: "Sam", 8: "Al_ex"}


@dataclass
class Line:
    id: int
    channel_id: int
    text: str


class FakeChannel:
    """The `FillSender` seam in memory, with Discord's nonce rule."""

    def __init__(self) -> None:
        self.lines: list[Line] = []
        self.nonces: dict[int, int] = {}
        self.send_failures: list[Exception] = []
        self.fail_after_posting: list[BaseException] = []
        self.history_failure: Exception | None = None
        self.forget_nonces = False  # the few minutes Discord remembers them are over

    @property
    def texts(self) -> list[str]:
        return [line.text for line in self.lines]

    async def player_name(self, channel_id: int, player_id: int) -> str:
        return NAMES[player_id]

    async def send_fill(self, channel_id: int, text: str, *, fill_id: int) -> int:
        if self.send_failures:
            raise self.send_failures.pop(0)
        if fill_id in self.nonces and not self.forget_nonces:
            return self.nonces[fill_id]
        line = Line(1000 + len(self.lines), channel_id, text)
        self.lines.append(line)
        self.nonces[fill_id] = line.id
        if self.fail_after_posting:
            raise self.fail_after_posting.pop(0)
        return line.id

    async def find_fill(
        self, channel_id: int, text: str, since: datetime, recorded: Collection[int]
    ) -> int | None:
        if self.history_failure is not None:
            raise self.history_failure
        for line in self.lines:
            if (line.channel_id, line.text) == (channel_id, text) and line.id not in recorded:
                return line.id
        return None


class Crash(BaseException):
    """The process dying: nothing after it runs."""


def _worker(session_factory, channel: FakeChannel, clock: FixedClock | None = None, **options) -> FillDelivery:
    return FillDelivery(
        session_factory,
        channel,
        clock=clock or FixedClock(NOW),
        sweep_seconds=60,
        health=HealthTracker("bot"),
        counters=new_counters(),
        retry_gap_seconds=0,
        **options,
    )


async def _set_channel(session_factory, channel_id: int = CHANNEL, at: datetime = NOW - timedelta(days=1)) -> None:
    async with session_factory() as session:
        await ChannelSettingRepository(session).set(PAPER_TRADING_CHANNEL, channel_id, at)
        await session.commit()


async def _fill(
    session_factory, player: int = 7, side: TradeSide = TradeSide.BUY, filled_at: datetime = NOW
) -> None:
    async with session_factory() as session:
        repo = PaperTradeRepository(session)
        request_id = await repo.request(player, "NVDA", side, 10, filled_at)
        await repo.fill(
            PaperFill(
                request_id=request_id,
                player_id=player,
                symbol="NVDA",
                side=side,
                shares=10,
                price=Decimal("182.4"),
                traded_at=filled_at - timedelta(seconds=3),
                filled_at=filled_at,
            )
        )
        await session.commit()


async def _states(session_factory) -> list[tuple[str, int | None]]:
    async with session_factory() as session:
        rows = await session.execute(select(PaperFillRow.delivery, PaperFillRow.message_id).order_by(PaperFillRow.id))
        return [(delivery, message_id) for delivery, message_id in rows]


async def test_each_fill_posts_once(session_factory):
    await _set_channel(session_factory)
    await _fill(session_factory)
    await _fill(session_factory, player=8, side=TradeSide.SELL)
    channel = FakeChannel()
    worker = _worker(session_factory, channel)

    await worker.deliver()
    await worker.deliver()

    assert channel.texts == [
        "Sam bought 10 NVDA at $182.40 (10:41 AM ET)",
        "Al\\_ex sold 10 NVDA at $182.40 (10:41 AM ET)",
    ]
    assert [line.channel_id for line in channel.lines] == [CHANNEL, CHANNEL]
    assert await _states(session_factory) == [("posted", 1000), ("posted", 1001)]


async def test_two_fills_that_read_the_same_both_post(session_factory):
    await _set_channel(session_factory)
    await _fill(session_factory)
    await _fill(session_factory)
    channel = FakeChannel()
    channel.send_failures = [RuntimeError("dropped")]
    worker = _worker(session_factory, channel)

    await worker.deliver()  # the first fails and the second posts
    await worker.deliver()  # the second's line is not taken for the first's

    assert len(channel.lines) == 2
    assert await _states(session_factory) == [("posted", 1001), ("posted", 1000)]


async def test_a_crash_mid_send_posts_it_once(session_factory):
    await _set_channel(session_factory)
    await _fill(session_factory)
    channel = FakeChannel()
    channel.fail_after_posting = [Crash()]
    with pytest.raises(Crash):
        await _worker(session_factory, channel).deliver()
    assert await _states(session_factory) == [("sending", None)]
    channel.forget_nonces = True

    await _worker(session_factory, channel).deliver()

    assert len(channel.lines) == 1
    assert await _states(session_factory) == [("posted", 1000)]


async def test_a_crash_before_the_send_loses_nothing(session_factory):
    await _set_channel(session_factory)
    await _fill(session_factory)
    channel = FakeChannel()
    channel.send_failures = [Crash()]
    with pytest.raises(Crash):
        await _worker(session_factory, channel).deliver()

    await _worker(session_factory, channel).deliver()

    assert len(channel.lines) == 1
    assert await _states(session_factory) == [("posted", 1000)]


async def test_a_line_already_sent_is_looked_for_in_the_channel_it_went_to(session_factory):
    await _set_channel(session_factory)
    await _fill(session_factory)
    channel = FakeChannel()
    channel.fail_after_posting = [TimeoutError()]
    worker = _worker(session_factory, channel)
    await worker.deliver()

    await _set_channel(session_factory, 66)
    await worker.deliver()

    assert [line.channel_id for line in channel.lines] == [CHANNEL]
    assert await _states(session_factory) == [("posted", 1000)]


async def test_unreadable_history_posts_nothing_until_it_can_be_read(session_factory):
    await _set_channel(session_factory)
    await _fill(session_factory)
    channel = FakeChannel()
    channel.fail_after_posting = [TimeoutError()]
    worker = _worker(session_factory, channel)
    await worker.deliver()
    channel.history_failure = TimeoutError()
    channel.forget_nonces = True

    await worker.deliver()
    assert len(channel.lines) == 1
    assert await _states(session_factory) == [("sending", None)]

    channel.history_failure = None
    await worker.deliver()
    assert await _states(session_factory) == [("posted", 1000)]


async def test_a_fill_over_an_hour_old_is_not_posted(session_factory):
    await _set_channel(session_factory)
    await _fill(session_factory, filled_at=NOW - timedelta(hours=1, seconds=1))
    await _fill(session_factory, filled_at=NOW - timedelta(hours=1))
    channel = FakeChannel()

    await _worker(session_factory, channel).deliver()

    assert len(channel.lines) == 1
    assert [state for state, _ in await _states(session_factory)] == ["stale", "posted"]


async def test_without_a_channel_nothing_posts_then_or_later(session_factory):
    await _fill(session_factory)
    channel = FakeChannel()
    worker = _worker(session_factory, channel)
    await worker.deliver()
    assert await _states(session_factory) == [("stale", None)]

    await _set_channel(session_factory, at=NOW)
    await worker.deliver()

    assert channel.lines == []


async def test_a_fill_made_before_the_channel_was_chosen_is_not_posted(session_factory):
    # The sweep had not seen it yet when the admin chose the channel.
    await _fill(session_factory, filled_at=NOW - timedelta(minutes=1))
    await _set_channel(session_factory, at=NOW)
    channel = FakeChannel()

    await _worker(session_factory, channel).deliver()

    assert channel.lines == []
    assert await _states(session_factory) == [("stale", None)]


async def test_refused_and_cancelled_trades_are_never_posted(session_factory):
    await _set_channel(session_factory)
    async with session_factory() as session:
        repo = PaperTradeRepository(session)
        refused = await repo.request(7, "NVDA", TradeSide.BUY, 1, NOW)
        cancelled = await repo.request(7, "NVDA", TradeSide.BUY, 1, NOW)
        await repo.refuse(refused, TradeRefusal.STALE_PRICE, RefusalFacts(), NOW)
        await repo.cancel(cancelled, NOW)
        await session.commit()
    channel = FakeChannel()

    await _worker(session_factory, channel).deliver()

    assert channel.lines == []


async def test_a_fill_that_cannot_be_posted_is_given_up_with_one_ping(session_factory, notices):
    await _set_channel(session_factory)
    await _fill(session_factory)
    channel = FakeChannel()
    response = SimpleNamespace(status=403, reason="Missing Permissions")
    channel.send_failures = [discord.Forbidden(response, "Missing Permissions")] * 5
    worker = _worker(session_factory, channel, max_attempts=2)

    for _ in range(4):
        await worker.deliver()

    assert channel.lines == []
    assert len(channel.send_failures) == 3  # not tried past the cap
    (notice,) = notices
    assert "NVDA was not posted: it failed 2 times" in notice


async def test_a_new_fill_wakes_the_bot(session_factory, migrated_db_url):
    async with await psycopg.AsyncConnection.connect(psycopg_conninfo(migrated_db_url), autocommit=True) as conn:
        await conn.execute(f'LISTEN "{FILL_NOTIFY_CHANNEL}"')
        await _fill(session_factory)
        async with asyncio.timeout(5):
            async for notify in conn.notifies():
                assert notify.channel == FILL_NOTIFY_CHANNEL
                break


async def test_the_worker_posts_on_a_wake_and_stops(session_factory):
    await _set_channel(session_factory)
    channel = FakeChannel()
    worker = _worker(session_factory, channel)
    task = asyncio.create_task(worker.run())
    await _fill(session_factory)

    async with asyncio.timeout(5):
        while not channel.lines:
            worker.wake.set()
            await asyncio.sleep(0.05)
    worker.request_stop()
    async with asyncio.timeout(5):
        await task


class StubTextChannel(discord.TextChannel):
    """A TextChannel as far as the sender uses one, without a gateway."""

    def __init__(self, messages: list[SimpleNamespace]) -> None:
        self.messages = messages
        self.sent: list[tuple[str, dict]] = []
        self.guild = SimpleNamespace(fetch_member=self._member)  # type: ignore[assignment]

    async def _member(self, player_id: int) -> SimpleNamespace:
        if player_id != 7:
            raise discord.NotFound(SimpleNamespace(status=404, reason="Not Found"), "Unknown Member")
        return SimpleNamespace(display_name="Sam")

    async def send(self, content: str, **kwargs) -> SimpleNamespace:  # type: ignore[override]
        self.sent.append((content, kwargs))
        return SimpleNamespace(id=1)

    async def history(self, **kwargs):  # type: ignore[override]
        for message in self.messages:
            yield message


async def test_the_discord_sender_pings_nobody_and_names_a_member_who_left():
    def message(message_id: int, content: str, author: int = 99) -> SimpleNamespace:
        return SimpleNamespace(id=message_id, content=content, author=SimpleNamespace(id=author))

    channel = StubTextChannel([message(1, "line", author=3), message(2, "other"), message(3, "line"), message(4, "line")])

    async def fetch_channel(_channel_id: int) -> StubTextChannel:
        return channel

    async def fetch_user(_user_id: int) -> SimpleNamespace:
        return SimpleNamespace(display_name="Gone")

    client = SimpleNamespace(get_channel=lambda _id: None, fetch_channel=fetch_channel, fetch_user=fetch_user)
    sender = DiscordFillSender(client, 99)  # type: ignore[arg-type]

    assert await sender.player_name(CHANNEL, 7) == "Sam"
    assert await sender.player_name(CHANNEL, 8) == "Gone"
    assert await sender.find_fill(CHANNEL, "line", NOW, {3}) == 4

    await sender.send_fill(CHANNEL, "@everyone bought", fill_id=12)
    ((content, options),) = channel.sent
    assert (content, options["nonce"]) == ("@everyone bought", "fill-12")
    assert options["allowed_mentions"].to_dict() == discord.AllowedMentions.none().to_dict()
