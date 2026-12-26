"""Presses of the Paper trade button every Report carries, and the form they open.

A Report's message holds a plain button naming its stock (`layout.paper_trade_button`).
Presses are recognised by that name alone, so they work after a restart, for any member and
on any Report, with nothing kept per message. The form hands what it was given to
`TradeCommand`, so it answers as `/trade` does.
"""

import re

import discord

from rs_bot.layout import PAPER_TRADE_PREFIX, paper_trade_button
from rs_bot.paper_render import (
    FORM_SHARES_HINT,
    FORM_SHARES_LABEL,
    FORM_SIDE_LABEL,
    FORM_SIDES,
    form_title,
)
from rs_bot.trade import TradeCommand
from rs_domain import TradeSide


class TradeForm(discord.ui.Modal):
    """Buy or sell one stock, and how many shares. Neither side is chosen beforehand."""

    def __init__(self, symbol: str, trades: TradeCommand) -> None:
        super().__init__(title=form_title(symbol))
        self._symbol = symbol
        self._trades = trades
        self.side: discord.ui.RadioGroup = discord.ui.RadioGroup(
            options=[
                discord.RadioGroupOption(label=label, value=side) for side, label in FORM_SIDES.items()
            ]
        )
        self.shares: discord.ui.TextInput = discord.ui.TextInput()
        self.add_item(discord.ui.Label(text=FORM_SIDE_LABEL, component=self.side))
        self.add_item(
            discord.ui.Label(
                text=FORM_SHARES_LABEL,
                description=FORM_SHARES_HINT,
                component=self.shares,
            )
        )

    async def on_submit(self, interaction: discord.Interaction) -> None:
        assert self.side.value is not None  # Discord does not submit without a choice
        await self._trades.run(interaction, TradeSide(self.side.value), self._symbol, self.shares.value)


def add_paper_trade_button(client: discord.Client, trades: TradeCommand) -> None:
    """Answer every press of a Paper trade button, whenever its message was posted."""

    class Press(
        discord.ui.DynamicItem[discord.ui.Button],
        template=re.escape(PAPER_TRADE_PREFIX) + r"(?P<symbol>.+)",
    ):
        def __init__(self, symbol: str) -> None:
            super().__init__(paper_trade_button(symbol))
            self.symbol = symbol

        @classmethod
        async def from_custom_id(
            cls, interaction: discord.Interaction, item: discord.ui.Item, match: re.Match[str]
        ) -> "Press":
            return cls(match["symbol"])

        async def callback(self, interaction: discord.Interaction) -> None:
            await interaction.response.send_modal(TradeForm(self.symbol, trades))

    client.add_dynamic_items(Press)
