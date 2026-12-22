"""`/report`: a member asks for one stock's Report and only they see it.

The ticker is logged only when something about its Report fails.
"""

import logging

import discord
from discord import app_commands
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from rs_bot.render import suggestion_label
from rs_bot.report import Report, build_report
from rs_domain import Clock
from rs_query import search_universe, universe_header, universe_listing

logger = logging.getLogger(__name__)

MAX_SUGGESTIONS = 25  # Discord's own cap
NOT_TRACKED = "I don't track that."
NO_UNIVERSE = "I have no list of stocks yet, so I cannot look that up. Try again after tonight's update."
FAILED = "The Report could not be built. Try again later."


def normalise_ticker(text: str) -> str:
    """The Universe's spelling of what a member typed: upper case, no leading `$`, and
    a class share with a dot (`BRK/B` and `BRK-B` are `BRK.B`)."""
    return text.strip().removeprefix("$").upper().replace("/", ".").replace("-", ".")


class ReportCommand:
    """`/report` without the command tree, from a typed ticker to the reply."""

    def __init__(self, session_factory: async_sessionmaker[AsyncSession], clock: Clock) -> None:
        self._session_factory = session_factory
        self._clock = clock

    async def suggest(self, typed: str) -> list[app_commands.Choice[str]]:
        try:
            async with self._session_factory() as session:
                found = await search_universe(session, normalise_ticker(typed), typed.strip(), MAX_SUGGESTIONS)
        except Exception:
            logger.exception("could not suggest stocks for /report")
            return []
        return [
            app_commands.Choice(name=suggestion_label(s.symbol, s.security_name), value=s.symbol)
            for s in found
        ]

    async def run(self, interaction: discord.Interaction, ticker: str) -> None:
        # Answering first: Discord fails a command not answered within 3 seconds.
        await interaction.response.defer(ephemeral=True, thinking=True)
        symbol = normalise_ticker(ticker)
        try:
            async with self._session_factory() as session:
                universe = await universe_header(session)
                listed = universe and await universe_listing(session, symbol, universe.snapshot_date)
            if universe is None:
                await interaction.followup.send(NO_UNIVERSE, ephemeral=True)
            elif listed is None:
                await interaction.followup.send(NOT_TRACKED, ephemeral=True)
            else:
                report = await build_report(self._session_factory, symbol, self._clock.now())
                await self._answer(interaction, symbol, report)
        except Exception:
            logger.exception("/report failed for %s", symbol)
            await interaction.followup.send(FAILED, ephemeral=True)

    async def _answer(self, interaction: discord.Interaction, symbol: str, report: Report) -> None:
        try:
            await interaction.followup.send(**report.message(), ephemeral=True)
        except discord.HTTPException:
            if report.image is None:
                raise
            logger.exception("could not attach the chart of the Report on %s", symbol)
            await interaction.followup.send(**report.without_chart().message(), ephemeral=True)


def add_report_command(tree: app_commands.CommandTree, reports: ReportCommand) -> None:
    @tree.command(name="report", description="Look up one stock, just for you")
    @app_commands.guild_only()
    @app_commands.describe(ticker="A ticker symbol or a company name")
    async def report(interaction: discord.Interaction, ticker: str) -> None:
        await reports.run(interaction, ticker)

    @report.autocomplete("ticker")
    async def suggest(interaction: discord.Interaction, current: str) -> list[app_commands.Choice[str]]:
        return await reports.suggest(current)
