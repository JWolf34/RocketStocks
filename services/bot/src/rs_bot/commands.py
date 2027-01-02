"""The slash commands the bot registers: `/report`, `/trade`, `/pings` and `/feedback` for every
member and the admin `/setup`.

Handlers are thin: each hands its arguments to `ReportCommand`, `TradeCommand`, `PingRoles`,
`PostingSettings`, `ChannelSettings`, `SetupOverview`, `FeedbackCommand` or `SchwabAuthFlow` and
sends the answer back. `/setup` is hidden from members who are not server administrators (Discord's
default member permissions; the Schwab sign-in then checks the owner or configured admin on
its own). Administrator is the one permission both John and the operator hold and no member
has by default; a server admin can still widen or narrow it in Server Settings, Integrations.

The Paper trade button on Reports is registered here too, as it trades as `/trade` does.
"""

from typing import cast

import discord
from discord import app_commands

from rs_bot.channels import PURPOSE_LABELS, ChannelInfo, ChannelSettings, channel_info
from rs_bot.feedback import FeedbackCommand, add_feedback_command
from rs_bot.pings import (
    DiscordGuildRoles,
    PingMember,
    PingMenu,
    PingRoles,
    role_info,
)
from rs_bot.posting import CHOICE_LABELS, PostingSettings
from rs_bot.report_command import ReportCommand, add_report_command
from rs_bot.schwab_auth import SchwabAuthFlow, add_schwab_command
from rs_bot.setup_show import SetupOverview
from rs_bot.trade import TradeCommand, add_trade_commands
from rs_bot.trade_button import add_paper_trade_button
from rs_bot.triggers import TRIGGER_LABELS

SETUP_PERMISSIONS = discord.Permissions(administrator=True)
MENU_TIMEOUT_SECONDS = 300.0

_TRIGGER_CHOICES = [app_commands.Choice(name=label, value=key) for key, label in TRIGGER_LABELS.items()]
_POSTING_CHOICES = [app_commands.Choice(name=label, value=key.value) for key, label in CHOICE_LABELS.items()]
_PURPOSE_CHOICES = [app_commands.Choice(name=label, value=key) for key, label in PURPOSE_LABELS.items()]


def _guild_roles(interaction: discord.Interaction) -> DiscordGuildRoles:
    return DiscordGuildRoles(lambda: interaction.guild)


def _member(interaction: discord.Interaction) -> PingMember:
    # Both commands are guild_only, so the user is a member of the guild.
    return cast(PingMember, interaction.user)


class _PingsSelect(discord.ui.Select):
    def __init__(self, pings: PingRoles, menu: PingMenu) -> None:
        options = [
            discord.SelectOption(
                label=choice.label, value=choice.trigger, description=choice.role.name, default=choice.on
            )
            for choice in menu.choices
        ]
        super().__init__(
            placeholder="Choose your Alert pings", min_values=0, max_values=len(options), options=options
        )
        self._pings = pings

    async def callback(self, interaction: discord.Interaction) -> None:
        await interaction.response.defer()
        menu = await self._pings.apply(
            _guild_roles(interaction), _member(interaction), set(self.values)
        )
        await interaction.edit_original_response(content=menu.text, view=_view(self._pings, menu))


def _view(pings: PingRoles, menu: PingMenu) -> discord.ui.View | None:
    if not menu.choices:
        return None
    view = discord.ui.View(timeout=MENU_TIMEOUT_SECONDS)
    view.add_item(_PingsSelect(pings, menu))
    return view


def add_pings_command(tree: app_commands.CommandTree, pings: PingRoles) -> None:
    @tree.command(name="pings", description="Choose which Alerts ping you")
    @app_commands.guild_only()
    async def pings_command(interaction: discord.Interaction) -> None:
        menu = await pings.menu(_guild_roles(interaction), _member(interaction))
        view = _view(pings, menu)
        if view is None:
            await interaction.response.send_message(menu.text, ephemeral=True)
        else:
            await interaction.response.send_message(menu.text, view=view, ephemeral=True)


def add_roles_commands(setup: app_commands.Group, pings: PingRoles) -> None:
    roles = app_commands.Group(name="roles", description="Which role each Alert pings", parent=setup)

    @roles.command(name="add", description="Make a Trigger's Alerts ping an existing role")
    @app_commands.describe(trigger="The Trigger", role="An existing role below mine")
    @app_commands.choices(trigger=_TRIGGER_CHOICES)
    async def add(interaction: discord.Interaction, trigger: str, role: discord.Role) -> None:
        await interaction.response.send_message(
            await pings.add(trigger, role_info(role), interaction.user.id), ephemeral=True
        )

    @roles.command(name="remove", description="Stop a Trigger's Alerts pinging a role")
    @app_commands.describe(trigger="The Trigger")
    @app_commands.choices(trigger=_TRIGGER_CHOICES)
    async def remove(interaction: discord.Interaction, trigger: str) -> None:
        await interaction.response.send_message(
            await pings.remove(trigger, interaction.user.id), ephemeral=True
        )

    @roles.command(name="show", description="Show which role each Trigger pings")
    async def show(interaction: discord.Interaction) -> None:
        await interaction.response.send_message(
            await pings.show(_guild_roles(interaction)), ephemeral=True
        )


def add_posting_command(setup: app_commands.Group, posting: PostingSettings) -> None:
    @setup.command(name="posting", description="Choose what a Trigger posts")
    @app_commands.describe(trigger="The Trigger", choice="What it posts")
    @app_commands.choices(trigger=_TRIGGER_CHOICES, choice=_POSTING_CHOICES)
    async def posting_command(interaction: discord.Interaction, trigger: str, choice: str) -> None:
        await interaction.response.send_message(
            await posting.set(trigger, choice, interaction.user.id), ephemeral=True
        )


def add_channels_commands(setup: app_commands.Group, channels: ChannelSettings) -> None:
    group = app_commands.Group(name="channels", description="Which channel posts go to", parent=setup)

    @group.command(name="add", description="Choose the channel for a kind of post")
    @app_commands.describe(purpose="What posts there", channel="A channel I can post in")
    @app_commands.choices(purpose=_PURPOSE_CHOICES)
    async def add(interaction: discord.Interaction, purpose: str, channel: discord.TextChannel) -> None:
        await interaction.response.send_message(
            await channels.add(purpose, channel_info(channel, purpose), interaction.user.id), ephemeral=True
        )

    @group.command(name="remove", description="Stop posting a kind of post")
    @app_commands.describe(purpose="What should no longer post")
    @app_commands.choices(purpose=_PURPOSE_CHOICES)
    async def remove(interaction: discord.Interaction, purpose: str) -> None:
        await interaction.response.send_message(
            await channels.remove(purpose, interaction.user.id), ephemeral=True
        )

    @group.command(name="show", description="Show which channel each kind of post goes to")
    async def show(interaction: discord.Interaction) -> None:
        await interaction.response.send_message(await channels.show(), ephemeral=True)


def add_show_command(setup: app_commands.Group, overview: SetupOverview) -> None:
    @setup.command(name="show", description="Show every setting and what is missing")
    async def show(interaction: discord.Interaction) -> None:
        def find_channel(channel_id: int, purpose: str) -> ChannelInfo | None:
            # /setup is guild_only, and only a text channel can be chosen.
            guild = cast(discord.Guild, interaction.guild)
            channel = cast("discord.TextChannel | None", guild.get_channel(channel_id))
            return None if channel is None else channel_info(channel, purpose)

        await interaction.response.send_message(
            await overview.show(find_channel, _guild_roles(interaction)), ephemeral=True
        )


def register_commands(
    tree: app_commands.CommandTree,
    *,
    flow: SchwabAuthFlow,
    pings: PingRoles,
    reports: ReportCommand,
    trades: TradeCommand,
    channels: ChannelSettings,
    posting: PostingSettings,
    overview: SetupOverview,
    feedback: FeedbackCommand,
    admin_user_id: int | None,
) -> None:
    setup = app_commands.Group(
        name="setup",
        description="Bot setup",
        guild_only=True,
        default_permissions=SETUP_PERMISSIONS,
    )
    add_schwab_command(setup, flow, admin_user_id)
    add_roles_commands(setup, pings)
    add_channels_commands(setup, channels)
    add_posting_command(setup, posting)
    add_show_command(setup, overview)
    tree.add_command(setup)
    add_pings_command(tree, pings)
    add_feedback_command(tree, feedback)
    add_report_command(tree, reports)
    add_trade_commands(tree, trades)
    add_paper_trade_button(tree.client, trades)
