"""The waiting trades in `/trade positions`: what each says, and cancelling one."""

import logging
from collections.abc import Sequence
from decimal import ROUND_CEILING
from itertools import batched

import discord
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from rs_bot.notices import trade_name
from rs_bot.render import cents, dollars, share_count, when
from rs_domain import Clock, PaperTradeRequest, TradeSide
from rs_persistence import PaperTradeRepository

logger = logging.getLogger(__name__)

CANCEL_PROMPT = "To cancel a waiting trade, choose it here."
CANCEL_FAILED = "I could not confirm the cancellation. Check /trade positions."
# A menu takes 25 options and a message five menus.
_OPTIONS_PER_MENU = 25
_MENUS = 5
CANCELLABLE = _OPTIONS_PER_MENU * _MENUS
CANCEL_PROMPT_FIRST = (
    f"{CANCEL_PROMPT} Only the first {CANCELLABLE} are offered: run /trade positions again for the rest."
)
CANCEL_SECONDS = 14 * 60.0  # Discord lets the private answer be edited for 15 minutes


def set_aside_text(trade: PaperTradeRequest) -> str:
    """What a waiting trade holds back."""
    assert trade.shares is not None  # set as it began to wait
    if trade.side is TradeSide.SELL:
        return f"{share_count(trade.shares)} set aside"
    assert trade.set_aside is not None
    return f"{cents(trade.set_aside, ROUND_CEILING)} set aside"


def waiting_line(trade: PaperTradeRequest, on_hold: bool) -> str:
    assert trade.shares is not None and trade.opens_at is not None
    name = trade_name(trade.side, trade.shares, trade.symbol)
    awaits = f"on hold, {trade.symbol} may have split" if on_hold else f"for the open {when(trade.opens_at)}"
    return f"{name[0].upper()}{name[1:]} · {set_aside_text(trade)} · {awaits}"


def waiting_answer(trade: PaperTradeRequest) -> str:
    """What a member is told as their trade begins to wait."""
    assert trade.shares is not None and trade.opens_at is not None
    name = trade_name(trade.side, trade.shares, trade.symbol)
    if trade.side is TradeSide.BUY:
        assert trade.set_aside is not None
        held = (
            f"{set_aside_text(trade)} at the last stored price, {dollars(trade.set_aside / trade.shares)} a share"
        )
    else:
        held = f"{set_aside_text(trade)}, and you can spend the proceeds once it fills"
    return (
        f"The market is closed, so your {name} is waiting. It fills at the next open, "
        f"{when(trade.opens_at)}.\n{held[0].upper()}{held[1:]}. See or cancel it with `/trade positions`."
    )


class _CancelMenu(discord.ui.Select):
    def __init__(self, view: "CancelView", trades: Sequence[PaperTradeRequest]) -> None:
        options = [
            discord.SelectOption(
                label=f"Cancel {trade_name(trade.side, trade.shares or 0, trade.symbol)}", value=str(trade.id)
            )
            for trade in trades
        ]
        super().__init__(placeholder="Cancel a waiting trade", options=options)
        self._cancel_view = view

    async def callback(self, interaction: discord.Interaction) -> None:
        await self._cancel_view.cancel(interaction, int(self.values[0]))


class CancelView(discord.ui.View):
    """The menus under a member's waiting trades. A bot restart ends them."""

    def __init__(
        self,
        session_factory: async_sessionmaker[AsyncSession],
        clock: Clock,
        trades: Sequence[PaperTradeRequest],
    ) -> None:
        super().__init__(timeout=CANCEL_SECONDS)
        self._session_factory = session_factory
        self._clock = clock
        # Set by the sender: the private message holding the menus.
        self.message: discord.WebhookMessage | None = None
        for page in batched(trades[:CANCELLABLE], _OPTIONS_PER_MENU, strict=False):
            self.add_item(_CancelMenu(self, page))

    async def cancel(self, interaction: discord.Interaction, request_id: int) -> None:
        await interaction.response.defer()
        try:
            answer = await self._cancel(interaction.user.id, request_id)
        except Exception:
            logger.exception("could not cancel waiting trade %d", request_id)
            answer = CANCEL_FAILED
        await interaction.followup.send(answer, ephemeral=True)

    async def _cancel(self, player_id: int, request_id: int) -> str:
        """Cancel the trade if it is still waiting, and say where it stands. The row's lock
        lets either this or a fill have it, never both."""
        async with self._session_factory() as session:
            repo = PaperTradeRepository(session)
            trade = await repo.get(request_id)
            if trade is None or trade.player_id != player_id or trade.shares is None:
                return CANCEL_FAILED
            cancelled = await repo.cancel_waiting(request_id, self._clock.now())
            await session.commit()
            fill = None if cancelled else await repo.fill_of(request_id)
        name = trade_name(trade.side, trade.shares, trade.symbol)
        if cancelled:
            return f"Cancelled your waiting {name}. It will not fill."
        # It waited when it was offered, so what did not fill it cancelled it.
        if fill is not None:
            return f"Too late: your waiting {name} had already filled at {dollars(fill.price)}."
        return f"Your waiting {name} was already cancelled."

    async def on_timeout(self) -> None:
        if self.message is None:
            return
        try:
            await self.message.edit(view=None)
        except discord.HTTPException:  # the member may have dismissed it
            logger.info("could not remove expired cancel menus", exc_info=True)
