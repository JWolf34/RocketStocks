"""`/report`: a member asks for one stock's Report and only they see it, until they share it.

The ticker is logged only when something about its Report fails.
"""

import logging

import discord
from discord import app_commands
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from rs_bot.render import Report, suggestion_label
from rs_bot.report import build_report, send_with_fallback
from rs_bot.report_share import ReportUses, ShareView
from rs_domain import Clock, TradingCalendar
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

    def __init__(
        self,
        session_factory: async_sessionmaker[AsyncSession],
        clock: Clock,
        counters: dict[str, int],
        *,
        calendar: TradingCalendar | None = None,
    ) -> None:
        self._session_factory = session_factory
        self._clock = clock
        self._counters = counters
        self._calendar = calendar
        self._uses = ReportUses(session_factory)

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
                now = self._clock.now()
                report = await build_report(
                    self._session_factory, symbol, now, counters=self._counters, calendar=self._calendar
                )
                view = await self._answer(interaction, symbol, report)
                view.use_id.set_result(await self._uses.record(interaction.user.id, now))
        except Exception:
            logger.exception("/report failed for %s", symbol)
            await interaction.followup.send(FAILED, ephemeral=True)

    async def _answer(self, interaction: discord.Interaction, symbol: str, report: Report) -> ShareView:
        """Sends the private answer; its Share button holds the Report that was shown."""

        async def send(shown: Report) -> ShareView:
            view = ShareView(shown, self._uses)
            view.message = await interaction.followup.send(
                **shown.message(), view=view, ephemeral=True, wait=True
            )
            return view

        # Retried after any failure: a private answer posted twice costs nobody else anything.
        view, _ = await send_with_fallback(
            report,
            send,
            refusal_log=f"could not attach the chart of the Report on {symbol}",
            retry_on=lambda exc: True,
        )
        return view


def add_report_command(tree: app_commands.CommandTree, reports: ReportCommand) -> None:
    @tree.command(name="report", description="Look up one stock, just for you")
    @app_commands.guild_only()
    @app_commands.describe(ticker="A ticker symbol or a company name")
    async def report(interaction: discord.Interaction, ticker: str) -> None:
        await reports.run(interaction, ticker)

    @report.autocomplete("ticker")
    async def suggest(interaction: discord.Interaction, current: str) -> list[app_commands.Choice[str]]:
        return await reports.suggest(current)
