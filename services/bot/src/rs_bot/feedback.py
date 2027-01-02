"""`/feedback`: a member fills in a form and the operator gets it as a direct message.

A DM, not an issue in the public tracker, because the words are a member's and were
written in a private server. Nothing is stored: when the DM fails the member gets their
text back to send again, and the operator gets an Ops ping without the text.
"""

import logging

import discord
from discord import app_commands

from rs_bot.token_notices import DirectMessenger
from rs_observability import notify_ops

logger = logging.getLogger(__name__)

# Leaves room for the lines around the text inside Discord's 2000-character message limit,
# both in the DM and in the reply that hands the text back.
MAX_FEEDBACK_LENGTH = 1500

KINDS = ("Something is wrong", "An idea", "Something else")

SENT = "Thanks, your feedback was sent."
NOT_SENT = "Your feedback could not be sent. Please try /feedback again later. This is what you wrote:"


class FeedbackCommand:
    """Sends one member's feedback on; discord-free so it is testable on its own."""

    def __init__(self, messenger: DirectMessenger) -> None:
        self._messenger = messenger

    async def submit(
        self, *, kind: str, text: str, user_id: int, user_name: str, channel_id: int | None
    ) -> str:
        """DM the feedback to the operator and return the message to show the member."""
        # The name too, because a phone may show the mention of someone it has not loaded as an id.
        sender = f"From <@{user_id}> ({discord.utils.escape_markdown(user_name)})"
        # A thread's id is its channel's id here, so feedback given in an Alert's thread links to it.
        where = "" if channel_id is None else f" in <#{channel_id}>"
        try:
            await self._messenger.send_dm(f"**Feedback: {kind}**\n{sender}{where}\n\n{text}")
        except Exception as exc:
            logger.exception("could not deliver feedback")
            await notify_ops(
                f"A member's /feedback could not be sent to you as a DM ({type(exc).__name__}). "
                "Check RS_BOT_ADMIN_USER_ID and that you accept DMs from the bot.",
                key="feedback-dm",
            )
            return f"{NOT_SENT}\n\n{text}"
        return SENT


class FeedbackModal(discord.ui.Modal, title="Share feedback"):
    def __init__(self, feedback: FeedbackCommand) -> None:
        super().__init__()
        self._feedback = feedback
        self.kind: discord.ui.Select = discord.ui.Select(
            options=[discord.SelectOption(label=kind) for kind in KINDS]
        )
        self.text: discord.ui.TextInput = discord.ui.TextInput(
            style=discord.TextStyle.paragraph, max_length=MAX_FEEDBACK_LENGTH
        )
        self.add_item(discord.ui.Label(text="What kind of feedback is it?", component=self.kind))
        self.add_item(
            discord.ui.Label(
                text="Your feedback",
                description="Sent privately, with your name, to whoever runs this bot.",
                component=self.text,
            )
        )

    async def on_submit(self, interaction: discord.Interaction) -> None:
        await interaction.response.defer(ephemeral=True, thinking=True)
        message = await self._feedback.submit(
            kind=self.kind.values[0],
            text=self.text.value,
            user_id=interaction.user.id,
            user_name=interaction.user.display_name,
            channel_id=interaction.channel_id,
        )
        await interaction.followup.send(message, ephemeral=True)


def add_feedback_command(tree: app_commands.CommandTree, feedback: FeedbackCommand) -> None:
    @tree.command(name="feedback", description="Share an idea or a problem with whoever runs this bot")
    @app_commands.guild_only()
    async def feedback_command(interaction: discord.Interaction) -> None:
        await interaction.response.send_modal(FeedbackModal(feedback))
