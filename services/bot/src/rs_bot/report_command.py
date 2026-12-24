"""`/report`: a member asks for one stock's Report and only they see it, until they share it.

The ticker is logged only when something about its Report fails.
"""

import logging

import discord
from discord import app_commands
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from rs_bot.render import Report
from rs_bot.report import build_report, send_with_fallback
from rs_bot.report_share import ReportUses, ShareView
from rs_bot.tickers import NOT_TRACKED, normalise_ticker, suggest_tickers
from rs_domain import Clock, TradingCalendar
from rs_query import universe_header, universe_listing

logger = logging.getLogger(__name__)

NO_UNIVERSE = "I have no list of stocks yet, so I cannot look that up. Try again after tonight's update."
FAILED = "The Report could not be built. Try again later."


class ReportCommand:
    """`/report` without the command tree, from a typed ticker to the reply."""

    def __init__(
        self,
        session_factory: async_sessionmaker[AsyncSession],
        clock: Clock,
        counters: dict[str, int],
        *,
        calendar: TradingCalendar,
    ) -> None:
        self._session_factory = session_factory
        self._clock = clock
        self._counters = counters
        self._calendar = calendar
        self._uses = ReportUses(session_factory)

    async def suggest(self, typed: str) -> list[app_commands.Choice[str]]:
        return await suggest_tickers(self._session_factory, typed)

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
        """Sends the private answer; its buttons hold the Report that was shown."""

        async def send(shown: Report) -> ShareView:
            view = ShareView(shown, self._uses)
            view.message = await interaction.followup.send(
                **shown.message(view), ephemeral=True, wait=True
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
