"""The Discord side of delivery: send, thread and history, behind the sweep's `AlertSender`.

Every send carries the row id as its nonce. discord.py 2.7.1 sends a given nonce with
`enforce_nonce` set, so Discord returns the message already created by the same author
with that nonce (inside a window of a few minutes) instead of making a second one. That
covers a resend soon after a crash only. A later check reads the channel's or thread's
history for the bot's own message whose footer names the row (`render.marked_row_id`, or
`render.marked_report_id` for a thread Report): the nonce is not relied on there, since
history reads do not reliably carry it. A Report's nonce is text, so it never equals a row id.
"""

import asyncio
import logging
from collections.abc import Callable, Collection, Sequence
from datetime import datetime, timedelta

import aiohttp
import discord

from rs_bot.channels import channel_info
from rs_bot.pings import GuildUnavailable
from rs_bot.render import Report, marked_report_id, marked_row_id
from rs_observability import HealthTracker, Source
from rs_persistence import ALERT_CHANNEL

logger = logging.getLogger(__name__)

# A send or a history read of a Report or a fill that hangs longer than this is a failure.
DISCORD_TIMEOUT_SECONDS = 30.0
# Discord's error code for starting a thread on a message that already has one.
_THREAD_ALREADY_EXISTS = 160004
# History is read from the first send's time minus this, so a skew between the database's
# clock and Discord's cannot hide the message.
HISTORY_MARGIN = timedelta(minutes=5)
# Discord's answer about one embed it will not take (a malformed or oversized body).
_REJECTED_EMBED_STATUS = 400


def report_nonce(alert_id: int) -> str:
    return f"report-{alert_id}"


def _discord_health(exc: Exception) -> bool | None:
    """What a failed send says about Discord: True when it answered (reachable), False when it
    is failing (a 5xx, a 429, a refused permission, a dropped connection), None when it says
    nothing (a bug in rendering or sending one Alert), so one bad Alert never flaps Discord."""
    if isinstance(exc, discord.HTTPException):
        return exc.status == _REJECTED_EMBED_STATUS
    if isinstance(exc, aiohttp.ClientError | OSError | TimeoutError | discord.ConnectionClosed):
        return False
    return None


async def report_discord_health(health: HealthTracker, exc: Exception) -> None:
    reachable = _discord_health(exc)
    if reachable:
        await health.report_ok(Source.DISCORD)
    elif reachable is False:
        await health.report_failed(Source.DISCORD, type(exc).__name__)


async def find_own_text(
    channel: discord.abc.Messageable, bot_user_id: int, text: str, since: datetime, recorded: Collection[int]
) -> int | None:
    """The bot's own message reading `text`, sent at or after `since` and not among
    `recorded`: how a message of plain text, with no footer to name its row, is found."""
    async for message in channel.history(limit=None, after=since - HISTORY_MARGIN):
        if message.author.id == bot_user_id and message.content == text and message.id not in recorded:
            return message.id
    return None


async def text_channel(client: discord.Client, channel_id: int) -> discord.TextChannel:
    """The text channel with this id, from the gateway's cache or else fetched."""
    channel = client.get_channel(channel_id) or await client.fetch_channel(channel_id)
    if not isinstance(channel, discord.TextChannel):
        raise TypeError(f"channel {channel_id} is not a text channel ({type(channel).__name__})")
    return channel


class ChannelSender:
    """AlertSender backed by the gateway client. Whatever concerns an Alert's own message is
    told its channel; a reply and a Report go to a thread."""

    def __init__(self, client: discord.Client, bot_user_id: int) -> None:
        self._client = client
        self._bot_user_id = bot_user_id

    async def channel_problem(self, channel_id: int) -> str | None:
        """Why Alerts cannot post in this channel, or None when they can. Raises when that
        cannot be told: Discord is failing, or the server is not known to the gateway."""
        try:
            async with asyncio.timeout(DISCORD_TIMEOUT_SECONDS):
                channel = await text_channel(self._client, channel_id)
        except discord.NotFound:
            return "it no longer exists"
        except discord.Forbidden:
            return "I am missing: View Channel"
        except TypeError:
            return "it is not a text channel"
        # An unavailable server's cache cannot be judged, and one not cached has no member.
        if channel.guild.unavailable or channel.guild.me is None:
            raise GuildUnavailable
        missing = channel_info(channel, ALERT_CHANNEL).missing
        return f"I am missing: {', '.join(missing)}" if missing else None

    async def send_alert(
        self, embed: discord.Embed, *, channel_id: int, nonce: int, role_ids: Sequence[int] = ()
    ) -> int:
        channel = await text_channel(self._client, channel_id)
        # An Alert pings exactly the roles of its Triggers, and nobody else.
        roles = [discord.Object(role_id) for role_id in role_ids]
        message = await channel.send(
            content=" ".join(f"<@&{role_id}>" for role_id in role_ids) or None,
            embed=embed,
            nonce=nonce,
            allowed_mentions=discord.AllowedMentions(
                everyone=False, users=False, roles=roles, replied_user=False
            ),
        )
        return message.id

    async def send_reply(self, thread_id: int, embed: discord.Embed, *, nonce: int) -> int:
        thread = await self._thread(thread_id)
        # A reply never pings anyone: roles are pinged by an Alert, once.
        message = await thread.send(
            embed=embed, nonce=nonce, allowed_mentions=discord.AllowedMentions.none()
        )
        return message.id

    async def send_report(self, thread_id: int, report: Report, *, alert_id: int) -> int:
        thread = await self._thread(thread_id)
        message = await thread.send(
            **report.message(), nonce=report_nonce(alert_id), allowed_mentions=discord.AllowedMentions.none()
        )
        return message.id

    async def open_thread(self, message_id: int, name: str, *, channel_id: int) -> int:
        channel = await text_channel(self._client, channel_id)
        try:
            thread = await channel.get_partial_message(message_id).create_thread(name=name)
        except discord.HTTPException as exc:
            if exc.code != _THREAD_ALREADY_EXISTS:
                raise
            # A crash between creating the thread and storing its id: a thread started from
            # a message has that message's id.
            logger.info("message %d already has a thread", message_id)
            return (await self._thread(message_id)).id
        return thread.id

    async def find_alert(self, row_id: int, since: datetime, *, channel_id: int) -> int | None:
        return await self._find(await text_channel(self._client, channel_id), marked_row_id, row_id, since)

    async def find_reply(self, thread_id: int, row_id: int, since: datetime) -> int | None:
        return await self._find(await self._thread(thread_id), marked_row_id, row_id, since)

    async def find_report(self, thread_id: int, alert_id: int, since: datetime) -> int | None:
        return await self._find(await self._thread(thread_id), marked_report_id, alert_id, since)

    async def _thread(self, thread_id: int) -> discord.Thread:
        thread = await self._client.fetch_channel(thread_id)
        if not isinstance(thread, discord.Thread):
            raise TypeError(f"channel {thread_id} is not a thread ({type(thread).__name__})")
        return thread

    async def _find(
        self,
        where: discord.abc.Messageable,
        marked: Callable[[discord.Embed], int | None],
        row_id: int,
        since: datetime,
    ) -> int | None:
        """The id of the bot's own message `marked` for `row_id`, or None. A failed read raises."""
        async for message in where.history(limit=None, after=since - HISTORY_MARGIN):
            if message.author.id != self._bot_user_id:
                continue
            if any(marked(embed) == row_id for embed in message.embeds):
                return message.id
        return None
