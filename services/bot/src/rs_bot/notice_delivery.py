"""Each notice sent once to its player as a direct message: its own store-then-sweep worker.

Stored by ingest, woken by NOTIFY, and swept every interval. Per row: commit a sending mark,
send with the row id in the nonce, record the message id. A row found still marked sending is
looked up in the player's direct messages first, and is not sent while those cannot be read.

A player who takes no direct messages is given up at once, with nothing else affected:
`/trade positions` still shows the change.
"""

import asyncio
import logging
from collections.abc import Collection
from contextlib import suppress
from datetime import datetime, timedelta
from typing import Protocol

import discord
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from rs_bot.discord_sender import DISCORD_TIMEOUT_SECONDS, find_own_text
from rs_bot.paper_render import notice_text
from rs_bot.report import report_unless_refused
from rs_bot.retry_gate import RetryGate
from rs_domain import Clock, Delivery
from rs_observability import HealthTracker, Source, unit_of_work
from rs_persistence import PaperNoticeRepository, PendingNotice

logger = logging.getLogger(__name__)


class NoticeSender(Protocol):
    """The Discord seam for direct messages. `find_dm` returns the bot's own message to the
    player reading `text`, sent at or after `since` and not among `recorded`, None when there
    is none, and raises when the history cannot be read."""

    async def send_dm(self, player_id: int, text: str, *, notice_id: int) -> int: ...

    async def find_dm(
        self, player_id: int, text: str, since: datetime, recorded: Collection[int]
    ) -> int | None: ...


class DiscordNoticeSender:
    """`NoticeSender` backed by the gateway client."""

    def __init__(self, client: discord.Client, bot_user_id: int) -> None:
        self._client = client
        self._bot_user_id = bot_user_id

    async def send_dm(self, player_id: int, text: str, *, notice_id: int) -> int:
        channel = await self._channel(player_id)
        message = await channel.send(
            text, nonce=f"notice-{notice_id}", allowed_mentions=discord.AllowedMentions.none()
        )
        return message.id

    async def find_dm(
        self, player_id: int, text: str, since: datetime, recorded: Collection[int]
    ) -> int | None:
        channel = await self._channel(player_id)
        return await find_own_text(channel, self._bot_user_id, text, since, recorded)

    async def _channel(self, player_id: int) -> discord.DMChannel:
        user = self._client.get_user(player_id) or await self._client.fetch_user(player_id)
        return user.dm_channel or await user.create_dm()


class NoticeDelivery:
    def __init__(
        self,
        session_factory: async_sessionmaker[AsyncSession],
        sender: NoticeSender,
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
        self._sweep_seconds = sweep_seconds
        self._health = health
        self._counters = counters
        self._max_attempts = max_attempts
        gap = sweep_seconds if retry_gap_seconds is None else retry_gap_seconds
        self._retries = RetryGate(clock, timedelta(seconds=gap))  # by notice id
        # Set by the LISTEN loop on NOTIFY and on every (re)connect.
        self.wake = asyncio.Event()
        self._stopping = asyncio.Event()

    def request_stop(self) -> None:
        """Finish the send in flight, then return."""
        self._stopping.set()
        self.wake.set()

    async def run(self) -> None:
        while not self._stopping.is_set():
            self.wake.clear()
            await self.deliver()
            with suppress(TimeoutError):
                await asyncio.wait_for(self.wake.wait(), timeout=self._sweep_seconds)

    async def deliver(self) -> None:
        """One pass over every notice not yet sent, oldest first. No failure leaves it."""
        try:
            async with self._session_factory() as session:
                pending = await PaperNoticeRepository(session).list_undelivered(self._max_attempts)
        except Exception:
            logger.exception("could not list the waiting notices")
            return
        for item in pending:
            if self._stopping.is_set():
                break
            with unit_of_work(notice_id=item.notice.id):
                if self._retries.held(item.notice.id):
                    continue
                try:
                    await self._deliver(item)
                except (discord.Forbidden, discord.NotFound):
                    await self._give_up(item)
                except Exception as exc:
                    await self._failed(item, exc)

    async def _deliver(self, item: PendingNotice) -> None:
        notice = item.notice
        text = item.post_text or notice_text(notice)
        if item.delivery is Delivery.SENDING:
            assert item.sending_at is not None
            async with self._session_factory() as session:
                recorded = await PaperNoticeRepository(session).recorded_messages(notice.player_id, text)
            async with asyncio.timeout(DISCORD_TIMEOUT_SECONDS):
                found = await self._sender.find_dm(notice.player_id, text, item.sending_at, recorded)
            if found is not None:
                await self._record(item, found)
                return
        async with self._session_factory() as session:
            marked = await PaperNoticeRepository(session).mark_sending(notice.id, text)
            await session.commit()  # the evidence a crash between send and record leaves
        if not marked:
            return
        async with asyncio.timeout(DISCORD_TIMEOUT_SECONDS):
            message_id = await self._sender.send_dm(notice.player_id, text, notice_id=notice.id)
        await self._health.report_ok(Source.DISCORD)
        await self._record(item, message_id)

    async def _record(self, item: PendingNotice, message_id: int) -> None:
        try:
            async with self._session_factory() as session:
                recorded = await PaperNoticeRepository(session).mark_posted(item.notice.id, message_id)
                await session.commit()
        except Exception:
            # It was sent, so this is no failed attempt: the row stays sending and the history
            # read records it.
            self._retries.hold(item.notice.id)
            logger.error("could not record the direct message message_id=%d", message_id, exc_info=True)
            return
        if recorded:
            self._counters["paper_dms_sent_total"] += 1

    async def _give_up(self, item: PendingNotice) -> None:
        logger.info("the player takes no direct message; their positions still show the change")
        try:
            async with self._session_factory() as session:
                await PaperNoticeRepository(session).mark_stale(item.notice.id)
                await session.commit()
        except Exception:
            self._retries.hold(item.notice.id)
            logger.exception("could not record the refused direct message")

    async def _failed(self, item: PendingNotice, exc: Exception) -> None:
        """Count one failed attempt, whatever failed; past the cap it is not tried again."""
        self._retries.hold(item.notice.id)
        self._counters["paper_dm_failures_total"] += 1
        logger.error("could not send a direct message", exc_info=exc)
        try:
            await report_unless_refused(self._health, exc)
            async with self._session_factory() as session:
                attempts = await PaperNoticeRepository(session).increment_post_attempts(item.notice.id)
                await session.commit()
            if attempts is not None and attempts >= self._max_attempts:
                self._counters["paper_dms_abandoned_total"] += 1
                logger.warning("gave up sending a direct message after %d attempts", attempts)
        except Exception:
            logger.exception("could not record the failed direct message")
