"""`/feedback`: the form, the DM the operator gets, and what happens when the DM fails."""

from types import SimpleNamespace

import discord
import pytest
from discord import app_commands

from rs_bot.feedback import (
    KINDS,
    MAX_FEEDBACK_LENGTH,
    NOT_SENT,
    SENT,
    FeedbackCommand,
    FeedbackModal,
    add_feedback_command,
)
from rs_bot.testing import FakeMessenger

MEMBER = 333
THREAD = 444


def _failing() -> FakeMessenger:
    messenger = FakeMessenger()
    messenger.fail = True
    return messenger


async def _submit(messenger: FakeMessenger, text: str = "Show the sector", **overrides) -> str:
    fields = {"kind": KINDS[1], "user_id": MEMBER, "user_name": "Sam", "channel_id": THREAD} | overrides
    return await FeedbackCommand(messenger).submit(text=text, **fields)


async def test_the_operator_gets_the_feedback_with_who_sent_it_and_where():
    messenger = FakeMessenger()

    assert await _submit(messenger) == SENT

    assert messenger.sent == ["**Feedback: An idea**\nFrom <@333> (Sam) in <#444>\n\nShow the sector"]


async def test_a_name_cannot_format_the_message_and_a_missing_channel_is_left_out():
    messenger = FakeMessenger()

    await _submit(messenger, user_name="**Sam**", channel_id=None)

    assert messenger.sent[0].splitlines()[1] == r"From <@333> (\*\*Sam\*\*)"


async def test_a_failed_dm_gives_the_member_their_text_back_and_pings_the_operator(notices):
    reply = await _submit(_failing(), text="my words")

    assert reply == f"{NOT_SENT}\n\nmy words"
    assert len(notices) == 1
    assert "/feedback" in notices[0] and "RuntimeError" in notices[0]
    assert "my words" not in notices[0]


async def test_the_longest_feedback_fits_one_discord_message_either_way(notices):
    text = "x" * MAX_FEEDBACK_LENGTH
    messenger = FakeMessenger()
    # The longest display name, every character of it escaped, and the longest ids.
    longest = {"kind": max(KINDS, key=len), "user_id": 2**64, "user_name": "*" * 32, "channel_id": 2**64}

    await _submit(messenger, text, **longest)
    returned = await _submit(_failing(), text, **longest)

    assert len(messenger.sent[0]) <= 2000
    assert len(returned) <= 2000


@pytest.fixture
def command() -> tuple[app_commands.Command, FakeMessenger]:
    messenger = FakeMessenger()
    tree = app_commands.CommandTree(discord.Client(intents=discord.Intents.default()))
    add_feedback_command(tree, FeedbackCommand(messenger))
    return tree.get_command("feedback"), messenger


async def test_every_member_can_open_the_form_and_submit_it_privately(command):
    feedback, messenger = command
    assert feedback.guild_only and feedback.default_permissions is None
    modals: list[FeedbackModal] = []
    calls: list[tuple] = []

    async def send_modal(modal):
        modals.append(modal)

    async def defer(**kwargs):
        calls.append(("defer", kwargs))

    async def send(content, **kwargs):
        calls.append((content, kwargs))

    interaction = SimpleNamespace(
        user=SimpleNamespace(id=MEMBER, display_name="Sam"),
        channel_id=THREAD,
        response=SimpleNamespace(send_modal=send_modal, defer=defer),
        followup=SimpleNamespace(send=send),
    )
    await feedback.callback(interaction)
    [modal] = modals

    # What Discord is sent: two labelled, required fields.
    kind, text = (label["component"] for label in modal.to_dict()["components"])
    assert [option["label"] for option in kind["options"]] == list(KINDS)
    assert kind["required"] and text["required"]
    assert text["max_length"] == MAX_FEEDBACK_LENGTH

    # What Discord sends back.
    modal._refresh(
        interaction,
        [
            {"type": 18, "id": 1, "component": {**kind, "values": [KINDS[0]]}},
            {"type": 18, "id": 3, "component": {**text, "value": "The chart is blank"}},
        ],
        {},
    )
    await modal.on_submit(interaction)

    assert messenger.sent == [
        "**Feedback: Something is wrong**\nFrom <@333> (Sam) in <#444>\n\nThe chart is blank"
    ]
    assert calls == [("defer", {"ephemeral": True, "thinking": True}), (SENT, {"ephemeral": True})]
