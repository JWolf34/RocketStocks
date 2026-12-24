"""`/trade leaderboard`: the players ranked by account value, each against SPY, private until
a member shares it.

Accounts are valued exactly as `/trade positions` values them. Members who left the server
are not shown.
"""

import asyncio
import logging
from collections.abc import Sequence
from dataclasses import dataclass
from datetime import date
from decimal import ROUND_FLOOR, Decimal
from itertools import batched
from typing import cast

import discord
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from rs_analysis.paper import (
    HeldPrice,
    SpyComparison,
    ValuedAccount,
    account_return,
    against_spy,
    price_age,
    rebuild_account,
    value_account,
)
from rs_bot.positions import record_view
from rs_bot.render import clip, day_text, eastern_time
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
# Both keep a row near a phone's width, and a message of them inside Discord's 2,000 characters.
NAME_WIDTH = 12
PLAYERS_PER_MESSAGE = 15
# The characters that reorder the text after them.
BIDI_CONTROLS = dict.fromkeys(map(ord, "\u202a\u202b\u202c\u202d\u202e\u2066\u2067\u2068\u2069"))


@dataclass(frozen=True)
class Standing:
    """One player's row."""

    name: str
    account: ValuedAccount
    spy: SpyComparison | None


def _moment(price: HeldPrice, today: date) -> str:
    """When a price was true, in words; a moment of today needs no date."""
    if price.at is None:
        return f"close of {day_text(price.day)}"
    if price.day == today:
        return eastern_time(price.at)
    return f"{day_text(price.day)}, {eastern_time(price.at)}"


def _as_of(standings: Sequence[Standing], today: date) -> str:
    """The oldest price used from the latest session, or of all when none is from it; an
    account using an older one says so on its own row."""
    prices = [holding.price for row in standings for holding in row.account.holdings]
    prices += [row.spy.price for row in standings if row.spy]
    if not prices:
        return ""
    oldest = min([p for p in prices if not p.old] or prices, key=price_age)
    return f" (as of {_moment(oldest, today)})"


def _shown_name(name: str) -> str:
    """A name that fits its column, cannot close the code block around it and carries no control
    that reorders its row."""
    return clip(name.translate(BIDI_CONTROLS).replace("`", "'"), NAME_WIDTH)


def leaderboard_pages(standings: Sequence[Standing], today: date) -> list[str]:
    """The ranked `standings` as the messages that show them."""
    names = [_shown_name(row.name) for row in standings]
    # Rounded down, so a value never reads as more than it is.
    values = [f"${row.account.value.quantize(Decimal(1), ROUND_FLOOR):,}" for row in standings]
    returns = [f"{account_return(row.account.value) * 100:+z.1f}%" for row in standings]
    ranks = len(str(len(standings)))
    name_width, value_width, return_width = (max(map(len, column)) for column in (names, values, returns))
    lines = []
    for rank, (row, name, value, change) in enumerate(zip(standings, names, values, returns, strict=True), 1):
        versus = "no price" if row.spy is None else f"{row.spy.excess * 100:+z.1f}"  # never "-0.0"
        line = (
            f"{rank:<{ranks}}  {name:<{name_width}}  {value:>{value_width}}  "
            f"{change:>{return_width}}  vs SPY {versus}"
        )
        if held := sorted(h.symbol for h in row.account.holdings if h.price.on_hold):
            line += f"\n{'':<{ranks}}  on hold, may have split: {', '.join(held)}"
        # A stock on hold has been said already.
        priced = (h.price for h in row.account.holdings if not h.price.on_hold)
        oldest = min(priced, key=price_age, default=None)
        if oldest is not None and oldest.old:
            line += f"\n{'':<{ranks}}  old price: {_moment(oldest, today)}"
        lines.append(line)
    title = f"**Leaderboard**{_as_of(standings, today)}"
    # SPY is one stock for every row, so it is said once.
    spy = [row.spy.price for row in standings if row.spy]
    old_spy = [price for price in spy if price.old]
    if held_spy := next((price for price in spy if price.on_hold), None):
        title += f"\nSPY is on hold, it may have split: vs SPY uses the {_moment(held_spy, today)}"
    elif old_spy:
        title += f"\nSPY's price is old: {_moment(min(old_spy, key=price_age), today)}"
    pages = ["```\n" + "\n".join(page) + "\n```" for page in batched(lines, PLAYERS_PER_MESSAGE, strict=False)]
    return [f"{title}\n{pages[0]}", *pages[1:]]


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
