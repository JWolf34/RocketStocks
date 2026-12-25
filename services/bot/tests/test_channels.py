"""`/setup channels`, from the interaction to the message sent and the row stored."""

import logging
from datetime import UTC, datetime, timedelta
from types import SimpleNamespace

import discord
import pytest
from discord import app_commands

from rs_bot.channels import ChannelSettings, channel_info
from rs_bot.commands import add_channels_commands
from rs_bot.testing import FixedClock
from rs_persistence import (
    ALERT_CHANNEL,
    PAPER_TRADING_CHANNEL,
    ChannelSetting,
    ChannelSettingRepository,
)

NOW = datetime(2026, 7, 6, 14, 35, tzinfo=UTC)
ADMIN = 900


class Interaction:
    def __init__(self) -> None:
        self.sent: list[str] = []
        self.response = SimpleNamespace(send_message=self._send)
        self.user = SimpleNamespace(id=ADMIN)

    async def _send(self, content: str, *, ephemeral: bool) -> None:
        assert ephemeral
        self.sent.append(content)


def _channel(channel_id: int = 55, **denied: bool) -> SimpleNamespace:
    """A text channel where the bot has every permission but the ones `denied`."""
    held = dict.fromkeys(
        (
            "view_channel",
            "send_messages",
            "embed_links",
            "attach_files",
            "read_message_history",
            "create_public_threads",
            "send_messages_in_threads",
        ),
        True,
    ) | denied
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


async def _stored(session_factory, purpose: str = PAPER_TRADING_CHANNEL) -> ChannelSetting | None:
    async with session_factory() as session:
        return await ChannelSettingRepository(session).get(purpose)


async def test_add_show_and_remove(channels, session_factory, clock):
    assert await channels("show") == "Alerts: no channel\nPaper trading: no channel"

    added = await channels("add", purpose=PAPER_TRADING_CHANNEL, channel=_channel())
    assert added == "Paper trading now posts in <#55>."
    assert await channels("show") == "Alerts: no channel\nPaper trading: <#55>"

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


@pytest.mark.parametrize("purpose", [ALERT_CHANNEL, PAPER_TRADING_CHANNEL])
def test_a_channel_with_every_permission_is_missing_none(purpose):
    info = channel_info(_channel(), purpose)

    assert (info.missing, info.charts_left_out) == ((), False)


async def test_alerts_are_chosen_shown_and_removed(channels, session_factory):
    added = await channels("add", purpose=ALERT_CHANNEL, channel=_channel())
    assert added == "Alerts now post in <#55>."
    assert await channels("show") == "Alerts: <#55>\nPaper trading: no channel"
    assert await _stored(session_factory) is None  # paper trading's is its own

    removed = await channels("remove", purpose=ALERT_CHANNEL)
    assert removed == (
        "Alerts no longer post in a channel. They wait for one to be chosen, "
        "and any over an hour old are not posted."
    )
    assert await _stored(session_factory, ALERT_CHANNEL) is None
    assert await channels("remove", purpose=ALERT_CHANNEL) == "Alerts have no channel set."


@pytest.mark.parametrize(
    ("permission", "name"),
    [
        ("view_channel", "View Channel"),
        ("send_messages", "Send Messages"),
        ("embed_links", "Embed Links"),
        ("read_message_history", "Read Message History"),
        ("create_public_threads", "Create Public Threads"),
        ("send_messages_in_threads", "Send Messages in Threads"),
    ],
)
async def test_alerts_refuse_a_channel_missing_any_permission_they_need(
    channels, session_factory, permission, name
):
    text = await channels("add", purpose=ALERT_CHANNEL, channel=_channel(**{permission: False}))

    assert text == f"I cannot post in <#55>, so I did not set it. I am missing: {name}."
    assert await _stored(session_factory, ALERT_CHANNEL) is None


async def test_alerts_without_attach_files_are_set_with_a_warning(channels, session_factory):
    text = await channels("add", purpose=ALERT_CHANNEL, channel=_channel(attach_files=False))

    assert text == "Alerts now post in <#55>. I am missing Attach Files there, so charts will be left out."
    assert (await _stored(session_factory, ALERT_CHANNEL)).channel_id == 55


@pytest.mark.parametrize("permission", ["embed_links", "create_public_threads", "attach_files"])
async def test_paper_trading_needs_no_more_than_it_did(channels, permission):
    text = await channels("add", purpose=PAPER_TRADING_CHANNEL, channel=_channel(**{permission: False}))

    assert text == "Paper trading now posts in <#55>."


@pytest.mark.parametrize("purpose", [ALERT_CHANNEL, PAPER_TRADING_CHANNEL])
async def test_each_change_is_logged_with_the_member_and_the_old_and_new_channel(channels, caplog, purpose):
    with caplog.at_level(logging.INFO, logger="rs_bot.channels"):
        await channels("add", purpose=purpose, channel=_channel())
        await channels("add", purpose=purpose, channel=_channel(66))
        await channels("add", purpose=purpose, channel=_channel(77, send_messages=False))  # refused
        await channels("remove", purpose=purpose)
        await channels("remove", purpose=purpose)  # nothing to change

    assert caplog.messages == [
        f"/setup channels: member {ADMIN} changed {purpose} from no channel to channel 55",
        f"/setup channels: member {ADMIN} changed {purpose} from channel 55 to channel 66",
        f"/setup channels: member {ADMIN} changed {purpose} from channel 66 to no channel",
    ]
