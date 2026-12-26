"""`/setup channels`: which channel each kind of post goes to.

An admin picks a channel the bot can post in; the choice is stored in the database and read on
every delivery pass, so it needs no restart. The kinds are Alerts and paper trading's fills.
Every change is logged with the member's Discord id and the old and new channel.

The logic here is discord-free over `ChannelInfo`. Every reply is ephemeral.
"""

import logging
from dataclasses import dataclass

import discord
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from rs_domain import Clock
from rs_persistence import (
    ALERT_CHANNEL,
    PAPER_TRADING_CHANNEL,
    ChannelSettingRepository,
)

logger = logging.getLogger(__name__)

PURPOSE_LABELS = {ALERT_CHANNEL: "Alerts", PAPER_TRADING_CHANNEL: "Paper trading"}

# What the bot needs to post each kind, besides View Channel, by the names Discord shows.
_NEEDED = {
    ALERT_CHANNEL: (
        "Send Messages",
        "Embed Links",
        "Read Message History",
        "Create Public Threads",
        "Send Messages in Threads",
    ),
    # History is to check, after a crash mid-send, whether the line already posted.
    PAPER_TRADING_CHANNEL: ("Send Messages", "Read Message History"),
}
_NOW_POSTS = {ALERT_CHANNEL: "Alerts now post", PAPER_TRADING_CHANNEL: "Paper trading now posts"}
_NONE_SET = {ALERT_CHANNEL: "Alerts have no channel set.", PAPER_TRADING_CHANNEL: "Paper trading has no channel set."}
_REMOVED = {
    ALERT_CHANNEL: (
        "Alerts no longer post in a channel. They wait for one to be chosen, "
        "and any over an hour old are not posted."
    ),
    PAPER_TRADING_CHANNEL: "Paper trading no longer posts in a channel. Trading still works.",
}


@dataclass(frozen=True)
class ChannelInfo:
    id: int
    # The permissions the bot lacks to post there, by the names Discord shows.
    missing: tuple[str, ...] = ()
    # The channel takes Alerts, but not their charts.
    charts_left_out: bool = False


def channel_info(channel: discord.TextChannel, purpose: str) -> ChannelInfo:
    """What the bot may do in `channel`, as far as posting `purpose` there needs."""
    allowed = channel.permissions_for(channel.guild.me)
    if not allowed.view_channel:
        # Without it the others read as missing too, whatever is set.
        return ChannelInfo(channel.id, ("View Channel",))
    missing = tuple(name for name in _NEEDED[purpose] if not getattr(allowed, name.lower().replace(" ", "_")))
    return ChannelInfo(channel.id, missing, purpose == ALERT_CHANNEL and not allowed.attach_files)


class ChannelSettings:
    def __init__(self, session_factory: async_sessionmaker[AsyncSession], clock: Clock) -> None:
        self._session_factory = session_factory
        self._clock = clock

    async def add(self, purpose: str, channel: ChannelInfo, member_id: int) -> str:
        """Choose `channel` for `purpose`, unless the bot could not post there."""
        if channel.missing:
            return (
                f"I cannot post in <#{channel.id}>, so I did not set it. "
                f"I am missing: {', '.join(channel.missing)}."
            )
        async with self._session_factory() as session:
            repo = ChannelSettingRepository(session)
            before = await repo.get(purpose)
            await repo.set(purpose, channel.id, self._clock.now())
            await session.commit()
        _log_change(member_id, purpose, None if before is None else before.channel_id, channel.id)
        text = f"{_NOW_POSTS[purpose]} in <#{channel.id}>."
        if channel.charts_left_out:
            text += " I am missing Attach Files there, so charts will be left out."
        return text

    async def remove(self, purpose: str, member_id: int) -> str:
        async with self._session_factory() as session:
            repo = ChannelSettingRepository(session)
            before = await repo.get(purpose)
            await repo.remove(purpose)
            await session.commit()
        if before is None:
            return _NONE_SET[purpose]
        _log_change(member_id, purpose, before.channel_id, None)
        return _REMOVED[purpose]

    async def show(self) -> str:
        lines = []
        async with self._session_factory() as session:
            repo = ChannelSettingRepository(session)
            for purpose, label in PURPOSE_LABELS.items():
                setting = await repo.get(purpose)
                lines.append(f"{label}: {'no channel' if setting is None else f'<#{setting.channel_id}>'}")
        return "\n".join(lines)


def _log_change(member_id: int, purpose: str, before: int | None, after: int | None) -> None:
    old, new = ("no channel" if channel_id is None else f"channel {channel_id}" for channel_id in (before, after))
    logger.info("/setup channels: member %d changed %s from %s to %s", member_id, purpose, old, new)
