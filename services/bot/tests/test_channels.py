"""`/setup channels`, from the interaction to the message sent and the row stored."""

from datetime import UTC, datetime, timedelta
from types import SimpleNamespace

import discord
import pytest
from discord import app_commands

from rs_bot.channels import ChannelSettings, channel_info
from rs_bot.commands import add_channels_commands
from rs_bot.testing import FixedClock
from rs_persistence import (
    PAPER_TRADING_CHANNEL,
    ChannelSetting,
    ChannelSettingRepository,
)

NOW = datetime(2026, 7, 6, 14, 35, tzinfo=UTC)


class Interaction:
    def __init__(self) -> None:
        self.sent: list[str] = []
        self.response = SimpleNamespace(send_message=self._send)

    async def _send(self, content: str, *, ephemeral: bool) -> None:
        assert ephemeral
        self.sent.append(content)


def _channel(channel_id: int = 55, **denied: bool) -> SimpleNamespace:
    """A text channel where the bot has every permission but the ones `denied`."""
    held = {"view_channel": True, "send_messages": True, "read_message_history": True} | denied
    permissions = discord.Permissions(**held)
    return SimpleNamespace(
        id=channel_id, guild=SimpleNamespace(me=object()), permissions_for=lambda _member: permissions
    )


@pytest.fixture
def clock() -> FixedClock:
    return FixedClock(NOW)


@pytest.fixture
def channels(session_factory, clock):
    setup = app_commands.Group(name="setup", description="Bot setup")
    add_channels_commands(setup, ChannelSettings(session_factory, clock))
    group = setup.get_command("channels")
    assert {c.name for c in group.commands} == {"add", "remove", "show"}

    async def run(name: str, **options) -> str:
        interaction = Interaction()
        await group.get_command(name).callback(interaction, **options)
        (content,) = interaction.sent
        return content

    return run


async def _stored(session_factory) -> ChannelSetting | None:
    async with session_factory() as session:
        return await ChannelSettingRepository(session).get(PAPER_TRADING_CHANNEL)


async def test_add_show_and_remove(channels, session_factory, clock):
    assert await channels("show") == "Paper trading: no channel"

    added = await channels("add", purpose=PAPER_TRADING_CHANNEL, channel=_channel())
    assert added == "Paper trading now posts in <#55>."
    assert await channels("show") == "Paper trading: <#55>"

    # Moving it keeps the time a channel was first chosen, so a fill in flight still posts.
    clock.advance(timedelta(minutes=5))
    await channels("add", purpose=PAPER_TRADING_CHANNEL, channel=_channel(66))
    assert await _stored(session_factory) == ChannelSetting(channel_id=66, set_at=NOW)

    removed = await channels("remove", purpose=PAPER_TRADING_CHANNEL)
    assert removed == "Paper trading no longer posts in a channel. Trading still works."
    assert await _stored(session_factory) is None
    assert await channels("remove", purpose=PAPER_TRADING_CHANNEL) == "Paper trading has no channel set."


@pytest.mark.parametrize(
    ("denied", "missing"),
    [
        ({"send_messages": False}, "Send Messages"),
        ({"read_message_history": False}, "Read Message History"),
        ({"send_messages": False, "read_message_history": False}, "Send Messages, Read Message History"),
        ({"view_channel": False, "send_messages": False}, "View Channel"),
    ],
)
async def test_add_refuses_a_channel_the_bot_cannot_post_in(channels, session_factory, denied, missing):
    text = await channels("add", purpose=PAPER_TRADING_CHANNEL, channel=_channel(**denied))

    assert text == f"I cannot post in <#55>, so I did not set it. I am missing: {missing}."
    assert await _stored(session_factory) is None


def test_a_channel_with_every_permission_is_missing_none():
    assert channel_info(_channel()).missing == ()
