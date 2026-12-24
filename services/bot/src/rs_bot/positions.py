"""`/trade positions`: a member's account at the latest prices, private until they share it."""

import logging
from collections.abc import Sequence
from datetime import datetime
from decimal import ROUND_FLOOR, Decimal
from itertools import batched

import discord
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from rs_analysis.paper import (
    STARTING_CASH,
    HeldPrice,
    PriceSource,
    ValuedAccount,
    ValuedHolding,
    account_return,
    rebuild_account,
    value_account,
)
from rs_bot.render import cents, day_text, dollars, share_count, when
from rs_bot.report_share import ShareButton, post_shared
from rs_domain import Clock, PaperView
from rs_persistence import PaperTradeRepository, PaperViewRepository
from rs_query import latest_prices

logger = logging.getLogger(__name__)

NO_ACCOUNT = (
    "You have no paper trading account yet. Your first filled trade opens one with "
    f"${STARTING_CASH:,} of pretend money: try `/trade buy`."
)
READ_FAILED = "Your positions could not be read. Try again later."
SHOW_FAILED = "I could not show all of your positions. Run /trade positions again to retry."
SHARE_FAILED = "I could not share your positions here. Run /trade positions again to retry."
SHARED_IN_PART = "Only part of your positions could be shared here."
# A message takes 25 fields and 6,000 characters; this many holdings stay well inside both.
HOLDINGS_PER_MESSAGE = 20


async def record_view(
    session_factory: async_sessionmaker[AsyncSession], player_id: int, view: PaperView, now: datetime
) -> None:
    """Store that a member opened `view`; failing to is logged and changes nothing they see."""
    try:
        async with session_factory() as session:
            await PaperViewRepository(session).record(player_id, view, now)
            await session.commit()
    except Exception:
        logger.exception("could not record that the %s were opened", view.value)


def _signed_cents(amount: Decimal) -> str:
    sign = "-" if amount < 0 else "+"
    return f"{sign}{cents(abs(amount))}"


def _percent(share: Decimal) -> str:
    return f"{share * 100:+.1f}%"


def _as_of(price: HeldPrice) -> str:
    """When a price was true: a moment as Discord shows it, a daily close as its date."""
    return f"close of {day_text(price.day)}" if price.at is None else when(price.at)


def _price_time(price: HeldPrice) -> str:
    """A holding's As-of line, saying when the price is the player's own, old or the only one."""
    text = _as_of(price) if price.at is None else f"as of {_as_of(price)}"
    if price.source is PriceSource.FILL:
        text = f"your fill price, {text}"
        if price.unstored:
            text = f"no market price stored yet, so {text}"
    if price.old:
        text = f"old price: {text}"
    return text[0].upper() + text[1:]


def _holding_field(holding: ValuedHolding) -> tuple[str, str]:
    lines = [
        f"Value {cents(holding.value)}",
        f"Gain {_signed_cents(holding.gain)} ({_percent(holding.gain_share)})",
        f"Average {dollars(holding.average_price)}, price {dollars(holding.price.amount)}",
        _price_time(holding.price),
    ]
    return f"{holding.symbol} · {share_count(holding.shares)}", "\n".join(lines)


def _summary(account: ValuedAccount) -> str:
    # Both rounded down: cash never reads as more than there is to spend, nor as more than the value.
    lines = [
        f"Account value **{cents(account.value, ROUND_FLOOR)}** ({_percent(account_return(account.value))})",
        f"Cash {cents(account.cash, ROUND_FLOOR)}",
    ]
    oldest = account.oldest_price
    if oldest:
        lines.append(f"Oldest price used: {_as_of(oldest)}")
    else:
        lines.append("You hold no stocks.")
    return "\n".join(lines)


def positions_embeds(account: ValuedAccount) -> list[discord.Embed]:
    """The account as the messages that show it, one field per holding."""
    embeds = [discord.Embed(title="Positions", description=_summary(account))]
    for number, page in enumerate(batched(account.holdings, HOLDINGS_PER_MESSAGE, strict=False)):
        if number:
            embeds.append(discord.Embed(title="Positions (continued)"))
        for holding in page:
            name, value = _holding_field(holding)
            embeds[-1].add_field(name=name, value=value, inline=False)
    return embeds


class PositionsShareView(ShareButton):
    """The Share button under a member's positions."""

    def __init__(self, embeds: Sequence[discord.Embed]) -> None:
        super().__init__(SHARE_FAILED)
        self._embeds = embeds

    async def _post(self, channel: discord.abc.Messageable, content: str) -> None:
        for number, embed in enumerate(self._embeds):
            await post_shared(channel, None if number else content, embed=embed)
            self._failed = SHARED_IN_PART  # what a failure from here on leaves behind


class PositionsCommand:
    """`/trade positions` without the command tree."""

    def __init__(self, session_factory: async_sessionmaker[AsyncSession], clock: Clock) -> None:
        self._session_factory = session_factory
        self._clock = clock

    async def run(self, interaction: discord.Interaction) -> None:
        # Answering first: Discord fails a command not answered within 3 seconds.
        await interaction.response.defer(ephemeral=True, thinking=True)
        player_id = interaction.user.id
        try:
            account = await self._account(player_id)
        except Exception:
            logger.exception("could not read a player's positions")
            await interaction.followup.send(READ_FAILED, ephemeral=True)
            return
        try:
            if account is None:
                await interaction.followup.send(NO_ACCOUNT, ephemeral=True)
            else:
                await self._show(interaction, positions_embeds(account))
        except Exception:
            logger.exception("could not show a player's positions")
            await interaction.followup.send(SHOW_FAILED, ephemeral=True)
        await record_view(self._session_factory, player_id, PaperView.POSITIONS, self._clock.now())

    async def _account(self, player_id: int) -> ValuedAccount | None:
        """The player's account at the latest prices, or None before their first fill."""
        async with self._session_factory() as session:
            fills = await PaperTradeRepository(session).fills(player_id)
            if not fills:
                return None
            prices = await latest_prices(session, rebuild_account(fills).holdings.keys())
        return value_account(fills, prices.readings, prices.closes, prices.market_day)

    async def _show(self, interaction: discord.Interaction, embeds: list[discord.Embed]) -> None:
        """Sends the private answer, the Share button under its last message."""
        for embed in embeds[:-1]:
            await interaction.followup.send(embed=embed, ephemeral=True)
        view = PositionsShareView(embeds)
        view.message = await interaction.followup.send(embed=embeds[-1], view=view, ephemeral=True, wait=True)
