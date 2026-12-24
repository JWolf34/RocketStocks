"""Each fill posted once in the paper trading channel: its own store-then-sweep worker.

Stored by ingest, woken by NOTIFY, and swept every interval. Per row: write the line, commit a
sending mark, send with the row id in the nonce, record the message id. A row found still
marked sending is looked up in that channel's history first, and is not sent while that cannot
be read. A line is plain text with no footer to name its row, so it is found by its text,
leaving out the messages recorded for other fills.

A fill is not posted when there is no channel, when it was filled before the channel was
chosen, or when it is over `ALERT_STALE_AFTER` old. One out of attempts is given up with one
Ops ping. This worker runs apart from the Alert sweep, so nothing here delays an Alert or a
Report.
"""

import asyncio
import logging
from collections.abc import Collection
from contextlib import suppress
from datetime import datetime, timedelta
from typing import Protocol

import discord
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from rs_bot.discord_sender import DISCORD_TIMEOUT_SECONDS, HISTORY_MARGIN
from rs_bot.report import report_unless_refused
from rs_bot.retry_gate import RetryGate
from rs_bot.trade import posted_text
from rs_domain import ALERT_STALE_AFTER, Clock, Delivery
from rs_observability import HealthTracker, Source, notify_ops, unit_of_work
from rs_persistence import (
    PAPER_TRADING_CHANNEL,
    ChannelSetting,
    ChannelSettingRepository,
    FillDeliveryRepository,
    PendingFill,
)

logger = logging.getLogger(__name__)


class FillSender(Protocol):
    """The Discord seam for fills. `find_fill` returns the bot's own message reading `text`,
    sent at or after `since` and not among `recorded`, None when there is none, and raises
    when the history cannot be read."""

    async def player_name(self, channel_id: int, player_id: int) -> str: ...

    async def send_fill(self, channel_id: int, text: str, *, fill_id: int) -> int: ...

    async def find_fill(
        self, channel_id: int, text: str, since: datetime, recorded: Collection[int]
    ) -> int | None: ...


class DiscordFillSender:
    """`FillSender` backed by the gateway client."""

    def __init__(self, client: discord.Client, bot_user_id: int) -> None:
        self._client = client
        self._bot_user_id = bot_user_id

    async def player_name(self, channel_id: int, player_id: int) -> str:
        """The name the server shows, or the account's for one who has left."""
        channel = await self._channel(channel_id)
        try:
            return (await channel.guild.fetch_member(player_id)).display_name
        except discord.NotFound:
            return (await self._client.fetch_user(player_id)).display_name

    async def send_fill(self, channel_id: int, text: str, *, fill_id: int) -> int:
        channel = await self._channel(channel_id)
        message = await channel.send(
            text, nonce=f"fill-{fill_id}", allowed_mentions=discord.AllowedMentions.none()
        )
        return message.id

    async def find_fill(
        self, channel_id: int, text: str, since: datetime, recorded: Collection[int]
    ) -> int | None:
        channel = await self._channel(channel_id)
        async for message in channel.history(limit=None, after=since - HISTORY_MARGIN):
            if message.author.id == self._bot_user_id and message.content == text and message.id not in recorded:
                return message.id
        return None

    async def _channel(self, channel_id: int) -> discord.TextChannel:
        channel = self._client.get_channel(channel_id) or await self._client.fetch_channel(channel_id)
        if not isinstance(channel, discord.TextChannel):
            raise TypeError(f"channel {channel_id} is not a text channel ({type(channel).__name__})")
        return channel


class FillDelivery:
    def __init__(
        self,
        session_factory: async_sessionmaker[AsyncSession],
        sender: FillSender,
        *,
        clock: Clock,
        sweep_seconds: float,
        health: HealthTracker,
        counters: dict[str, int],
        max_attempts: int = 5,
        retry_gap_seconds: float | None = None,
    ) -> None:
        self._session_factory = session_factory
        self._sender = sender
        self._clock = clock
        self._sweep_seconds = sweep_seconds
        self._health = health
        self._counters = counters
        self._max_attempts = max_attempts
        gap = sweep_seconds if retry_gap_seconds is None else retry_gap_seconds
        self._retries = RetryGate(clock, timedelta(seconds=gap))  # by fill row id
        # Set by the LISTEN loop on NOTIFY and on every (re)connect.
        self.wake = asyncio.Event()
        self._stopping = asyncio.Event()

    def request_stop(self) -> None:
        """Finish the post in flight, then return."""
        self._stopping.set()
        self.wake.set()

    async def run(self) -> None:
        while not self._stopping.is_set():
            self.wake.clear()
            await self.deliver()
            with suppress(TimeoutError):
                await asyncio.wait_for(self.wake.wait(), timeout=self._sweep_seconds)

    async def deliver(self) -> None:
        """One pass over every waiting fill, oldest first. No failure leaves it."""
        try:
            async with self._session_factory() as session:
                pending = await FillDeliveryRepository(session).list_undelivered(self._max_attempts)
                # The channel is read after the fills, so none of them is judged against an older choice.
                channel = await ChannelSettingRepository(session).get(PAPER_TRADING_CHANNEL)
        except Exception:
            logger.exception("could not list the waiting fills")
            return
        for item in pending:
            if self._stopping.is_set():
                break
            with unit_of_work(fill_id=item.id):
                if self._retries.held(item.id):
                    continue
                try:
                    await self._deliver(item, channel)
                except Exception as exc:
                    await self._failed(item, exc)

    async def _deliver(self, item: PendingFill, channel: ChannelSetting | None) -> None:
        too_old = self._clock.now() - item.fill.filled_at > ALERT_STALE_AFTER
        if item.delivery is Delivery.SENDING:
            try:
                found = await self._find(item)
            except Exception as exc:
                # It may have posted, so it is not sent; past the limit it is given up.
                await report_unless_refused(self._health, exc)
                logger.error("could not read history to check the fill - not posting it", exc_info=True)
                if too_old and await self._settle_stale(item):
                    await self._given_up(item, "the channel history could not be read for an hour")
                self._retries.hold(item.id)
                return
            if found is not None:
                logger.warning("the fill was sent and never recorded: recording message_id=%d", found)
                await self._record(item, found, discord.utils.snowflake_time(found))
                return

        if channel is None or item.fill.filled_at < channel.set_at or too_old:
            if await self._settle_stale(item):
                logger.info("fill not posted: %s", "over an hour old" if too_old else "no channel for it")
            return

        text = item.post_text or await self._line(channel.channel_id, item)
        async with self._session_factory() as session:
            marked = await FillDeliveryRepository(session).mark_sending(item.id, channel.channel_id, text)
            await session.commit()  # the evidence a crash between send and record leaves
        if not marked:
            return
        async with asyncio.timeout(DISCORD_TIMEOUT_SECONDS):
            message_id = await self._sender.send_fill(channel.channel_id, text, fill_id=item.id)
        await self._health.report_ok(Source.DISCORD)
        await self._record(item, message_id)

    async def _line(self, channel_id: int, item: PendingFill) -> str:
        async with asyncio.timeout(DISCORD_TIMEOUT_SECONDS):
            name = await self._sender.player_name(channel_id, item.fill.player_id)
        return posted_text(name, item.fill)

    async def _find(self, item: PendingFill) -> int | None:
        # A row is marked sending with its stamp, channel and line.
        assert item.sending_at is not None and item.channel_id is not None and item.post_text is not None
        async with self._session_factory() as session:
            recorded = await FillDeliveryRepository(session).recorded_messages(item.channel_id, item.post_text)
        async with asyncio.timeout(DISCORD_TIMEOUT_SECONDS):
            return await self._sender.find_fill(item.channel_id, item.post_text, item.sending_at, recorded)

    async def _record(self, item: PendingFill, message_id: int, sent_at: datetime | None = None) -> None:
        try:
            async with self._session_factory() as session:
                recorded = await FillDeliveryRepository(session).mark_posted(item.id, message_id, sent_at)
                await session.commit()
        except Exception:
            # It is in the channel, so this is no failed attempt: the row stays sending and
            # the history read records it.
            self._retries.hold(item.id)
            logger.error("could not record the fill message_id=%d", message_id, exc_info=True)
            return
        if recorded:
            self._counters["fills_posted_total"] += 1
            logger.info("posted the fill message_id=%d", message_id)

    async def _settle_stale(self, item: PendingFill) -> bool:
        async with self._session_factory() as session:
            settled = await FillDeliveryRepository(session).mark_stale(item.id)
            await session.commit()
        return settled

    async def _failed(self, item: PendingFill, exc: Exception) -> None:
        """Count one failed attempt, whatever failed; give the fill up at the cap."""
        self._retries.hold(item.id)
        self._counters["fill_post_failures_total"] += 1
        logger.error("could not post the fill of %s", item.fill.symbol, exc_info=exc)
        try:
            await report_unless_refused(self._health, exc)
            async with self._session_factory() as session:
                attempts = await FillDeliveryRepository(session).increment_post_attempts(item.id)
                await session.commit()
            if attempts is not None and attempts >= self._max_attempts:
                await self._given_up(item, f"it failed {attempts} times")
        except Exception:
            logger.exception("could not record the failed fill")

    async def _given_up(self, item: PendingFill, why: str) -> None:
        self._counters["fills_abandoned_total"] += 1
        logger.warning("gave up posting the fill of %s: %s", item.fill.symbol, why)
        # One cause, one ping: a failing Discord has its own.
        if not self._health.is_failing(Source.DISCORD):
            await notify_ops(
                f"Paper fill #{item.id} {item.fill.symbol} was not posted: {why}. "
                "The trade itself is filled. See the bot logs.",
                key=f"fill-given-up:{item.id}",
            )
