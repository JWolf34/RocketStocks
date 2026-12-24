"""`/setup channels`: which channel each kind of post goes to.

An admin picks a channel the bot can post in; the choice is stored in the database and read on
every delivery pass, so it needs no restart. The one kind so far is paper trading's fills.

The logic here is discord-free over `ChannelInfo`. Every reply is ephemeral.
"""

from dataclasses import dataclass

import discord
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from rs_domain import Clock
from rs_persistence import PAPER_TRADING_CHANNEL, ChannelSettingRepository

PURPOSE_LABELS = {PAPER_TRADING_CHANNEL: "Paper trading"}


@dataclass(frozen=True)
class ChannelInfo:
    id: int
    # The permissions the bot lacks to post there, by the names Discord shows.
    missing: tuple[str, ...] = ()


def channel_info(channel: discord.TextChannel) -> ChannelInfo:
    allowed = channel.permissions_for(channel.guild.me)
    if not allowed.view_channel:
        # Without it the others read as missing too, whatever is set.
        return ChannelInfo(channel.id, ("View Channel",))
    needed = {
        "Send Messages": allowed.send_messages,
        # To check, after a crash mid-send, whether the line already posted.
        "Read Message History": allowed.read_message_history,
    }
    return ChannelInfo(channel.id, tuple(name for name, held in needed.items() if not held))


class ChannelSettings:
    def __init__(self, session_factory: async_sessionmaker[AsyncSession], clock: Clock) -> None:
        self._session_factory = session_factory
        self._clock = clock

    async def add(self, purpose: str, channel: ChannelInfo) -> str:
        """Choose `channel` for `purpose`, unless the bot could not post there."""
        if channel.missing:
            return (
                f"I cannot post in <#{channel.id}>, so I did not set it. "
                f"I am missing: {', '.join(channel.missing)}."
            )
        async with self._session_factory() as session:
            await ChannelSettingRepository(session).set(purpose, channel.id, self._clock.now())
            await session.commit()
        return f"{PURPOSE_LABELS[purpose]} now posts in <#{channel.id}>."

    async def remove(self, purpose: str) -> str:
        async with self._session_factory() as session:
            removed = await ChannelSettingRepository(session).remove(purpose)
            await session.commit()
        if not removed:
            return f"{PURPOSE_LABELS[purpose]} has no channel set."
        return f"{PURPOSE_LABELS[purpose]} no longer posts in a channel. Trading still works."

    async def show(self) -> str:
        lines = []
        async with self._session_factory() as session:
            repo = ChannelSettingRepository(session)
            for purpose, label in PURPOSE_LABELS.items():
                setting = await repo.get(purpose)
                lines.append(f"{label}: {'no channel' if setting is None else f'<#{setting.channel_id}>'}")
        return "\n".join(lines)
