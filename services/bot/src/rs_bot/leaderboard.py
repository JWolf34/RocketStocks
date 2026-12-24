"""`/trade leaderboard`: the players ranked by account value, each against SPY, private until
a member shares it.

Accounts are valued exactly as `/trade positions` values them. Members who left the server
are not shown.
"""

import asyncio
import logging
from collections.abc import Sequence
from typing import cast

import discord
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from rs_analysis.paper import against_spy, rebuild_account, value_account
from rs_bot.paper_render import Standing, leaderboard_pages
from rs_bot.positions import record_view
from rs_bot.report_share import ShareButton, post_shared
from rs_domain import BENCHMARK, Clock, PaperFill, PaperView, eastern_day
from rs_persistence import PaperSplitRepository, PaperTradeRepository
from rs_query import latest_prices

logger = logging.getLogger(__name__)

NOBODY = "Nobody is on the Leaderboard yet. A player's first filled trade puts them on it: try `/trade buy`."
READ_FAILED = "The Leaderboard could not be read. Try again later."
SHOW_FAILED = "I could not show all of the Leaderboard. Run /trade leaderboard again to retry."
SHARE_FAILED = "I could not share the Leaderboard here. Run /trade leaderboard again to retry."
SHARED_IN_PART = "Only part of the Leaderboard could be shared here."


async def _member(guild: discord.Guild, player_id: int) -> discord.Member | None:
    """The player as a member of `guild`, or None once they have left it."""
    # Asked of Discord itself: without the members intent the bot holds no list of them.
    try:
        return await guild.fetch_member(player_id)
    except discord.NotFound:
        return None


class LeaderboardShareView(ShareButton):
    """The Share button under the Leaderboard."""

    def __init__(self, pages: Sequence[str]) -> None:
        super().__init__(SHARE_FAILED)
        self._pages = pages

    async def _post(self, channel: discord.abc.Messageable, content: str) -> None:
        for number, page in enumerate(self._pages):
            await post_shared(channel, page if number else f"{content}\n{page}")
            self._failed = SHARED_IN_PART  # what a failure from here on leaves behind


class LeaderboardCommand:
    """`/trade leaderboard` without the command tree."""

    def __init__(self, session_factory: async_sessionmaker[AsyncSession], clock: Clock) -> None:
        self._session_factory = session_factory
        self._clock = clock

    async def run(self, interaction: discord.Interaction) -> None:
        # Answering first: Discord fails a command not answered within 3 seconds.
        await interaction.response.defer(ephemeral=True, thinking=True)
        try:
            pages = await self._pages(cast(discord.Guild, interaction.guild))  # the group is guild_only
        except Exception:
            logger.exception("could not read the Leaderboard")
            await interaction.followup.send(READ_FAILED, ephemeral=True)
            return
        try:
            if pages:
                await self._show(interaction, pages)
            else:
                await interaction.followup.send(NOBODY, ephemeral=True)
        except Exception:
            logger.exception("could not show the Leaderboard")
            await interaction.followup.send(SHOW_FAILED, ephemeral=True)
        await record_view(self._session_factory, interaction.user.id, PaperView.LEADERBOARD, self._clock.now())

    async def _pages(self, guild: discord.Guild) -> list[str]:
        """The Leaderboard of the players still in `guild`; no pages when there are none."""
        async with self._session_factory() as session:
            holds = await PaperSplitRepository(session).holds()
            players = await PaperTradeRepository(session).records_by_player()
            symbols = {symbol for record in players.values() for symbol in rebuild_account(record).holdings}
            prices = await latest_prices(session, symbols | {BENCHMARK})
        members = await asyncio.gather(*(_member(guild, player_id) for player_id in players))
        standings = []
        for member, record in zip(members, players.values(), strict=True):
            if member is None:
                continue
            account = value_account(record, prices.readings, prices.closes, prices.market_day, holds)
            # A closed position is no fill: the account opened with the first fill.
            opening = next(event for event in record if isinstance(event, PaperFill))
            spy = against_spy(account, opening, prices.readings, prices.closes, prices.market_day, holds)
            standings.append(Standing(member.display_name, account, spy))
        if not standings:
            return []
        standings.sort(key=lambda row: (-row.account.value, row.name.casefold()))
        return leaderboard_pages(standings, eastern_day(self._clock.now()))

    async def _show(self, interaction: discord.Interaction, pages: list[str]) -> None:
        """Sends the private answer, the Share button under its last message."""
        for page in pages[:-1]:
            await interaction.followup.send(page, ephemeral=True)
        view = LeaderboardShareView(pages)
        view.message = await interaction.followup.send(pages[-1], view=view, ephemeral=True, wait=True)
