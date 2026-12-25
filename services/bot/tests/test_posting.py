"""`/setup posting`, from the interaction to the message sent, the row stored and the log."""

import logging
from types import SimpleNamespace

import pytest
from discord import app_commands

from rs_bot.commands import add_posting_command
from rs_bot.posting import PostingSettings
from rs_domain import POPULARITY_SURGE, VOLUME_SURGE, PostingChoice
from rs_persistence import TriggerPostingRepository, TriggerPostingRow

ADMIN = 42


class Interaction:
    def __init__(self) -> None:
        self.sent: list[str] = []
        self.user = SimpleNamespace(id=ADMIN)
        self.response = SimpleNamespace(send_message=self._send)

    async def _send(self, content: str, *, ephemeral: bool) -> None:
        assert ephemeral
        self.sent.append(content)


@pytest.fixture
def command(session_factory) -> app_commands.Command:
    setup = app_commands.Group(name="setup", description="Bot setup")
    add_posting_command(setup, PostingSettings(session_factory))
    return setup.get_command("posting")


async def _run(command: app_commands.Command, trigger: str, choice: PostingChoice) -> str:
    interaction = Interaction()
    await command.callback(interaction, trigger=trigger, choice=choice.value)
    (content,) = interaction.sent
    return content


async def _choices(session_factory) -> dict[str, PostingChoice]:
    async with session_factory() as session:
        return await TriggerPostingRepository(session).choices()


def test_the_command_offers_every_trigger_and_choice(command):
    offered = {p.display_name: [c.name for c in p.choices] for p in command.parameters}
    assert offered == {
        "trigger": ["Popularity surge", "Volume surge"],
        "choice": ["Off", "On", "Price moves only"],
    }


async def test_with_nothing_stored_popularity_posts_alone(session_factory):
    assert await _choices(session_factory) == {POPULARITY_SURGE: PostingChoice.ON}


@pytest.mark.parametrize(
    ("trigger", "choice", "said"),
    [
        (POPULARITY_SURGE, PostingChoice.OFF, "Popularity surge posting is now Off. It takes effect at its next run, within half an hour."),
        (VOLUME_SURGE, PostingChoice.ON, "Volume surge posting is now On. It takes effect at its next run, within a minute."),
        (VOLUME_SURGE, PostingChoice.PRICE_MOVES, "Volume surge posting is now Price moves only. It takes effect at its next run, within a minute."),
    ],
)
async def test_a_choice_is_stored_and_the_answer_says_when_it_applies(command, session_factory, trigger, choice, said):
    answer = await _run(command, trigger, choice)

    assert answer == f"{said} An Alert already stored still posts, within an hour of its hit."
    assert (await _choices(session_factory))[trigger] is choice


async def test_price_moves_only_is_refused_for_another_trigger_and_nothing_is_stored(command, session_factory, caplog):
    with caplog.at_level(logging.INFO, logger="rs_bot.posting"):
        answer = await _run(command, POPULARITY_SURGE, PostingChoice.PRICE_MOVES)

    assert answer == (
        "Price moves only applies to Volume surge alone: a Popularity surge hit has no price move "
        "to go by. Nothing changed."
    )
    async with session_factory() as session:
        assert await session.get(TriggerPostingRow, POPULARITY_SURGE) is None
    assert caplog.records == []


async def test_each_change_is_logged_with_the_member_and_the_old_and_new_choice(command, caplog):
    with caplog.at_level(logging.INFO, logger="rs_bot.posting"):
        await _run(command, VOLUME_SURGE, PostingChoice.ON)
        await _run(command, VOLUME_SURGE, PostingChoice.PRICE_MOVES)

    assert [record.getMessage() for record in caplog.records] == [
        f"/setup posting: member {ADMIN} changed volume_surge from off to on",
        f"/setup posting: member {ADMIN} changed volume_surge from on to price_moves",
    ]
