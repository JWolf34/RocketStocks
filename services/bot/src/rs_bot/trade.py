"""`/trade`: a member buys or sells with pretend money, or looks at their positions or the
Leaderboard, and only they see the answer.

The bot never fills a trade: it stores a request, which wakes ingest, and reports what
ingest made of it, waiting for the open included. It never calls Schwab. A request ingest has
not settled within a minute is cancelled here, so it cannot fill later by surprise.
"""

import asyncio
import logging
import re
from collections.abc import Awaitable, Callable

import discord
from discord import app_commands
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from rs_bot.leaderboard import LeaderboardCommand
from rs_bot.paper_render import FAILED, filled_text, refused_text, waiting_answer
from rs_bot.positions import PositionsCommand
from rs_bot.tickers import normalise_ticker, suggest_tickers
from rs_domain import Clock, TradeSide, TradeState
from rs_persistence import TRADE_REQUEST_WINDOW, PaperTradeRepository

logger = logging.getLogger(__name__)

BAD_SHARES = "The number of shares must be a whole number above zero."
BAD_SELL_SHARES = "The number of shares must be a whole number above zero, or `all`."
CANCELLED = "The trade was not settled within a minute, so it was cancelled. It will not fill."
WAITING_CANCELLED = "The trade was cancelled. It will not fill. See /trade positions."
UNKNOWN_OUTCOME = (
    "I could not check on your trade. See /trade positions before you place it again: "
    "while the market is closed it may be waiting for the open."
)
# Far beyond any account, and well within what the database holds.
_SHARE_COUNT = re.compile(r"[0-9]{1,12}")


def parse_shares(text: str) -> int | None:
    """The whole number above zero that `text` spells, or None."""
    text = text.strip()
    return int(text) or None if _SHARE_COUNT.fullmatch(text) else None


class TradeCommand:
    """`/trade` without the command tree, from what a member typed to the reply."""

    def __init__(
        self,
        session_factory: async_sessionmaker[AsyncSession],
        clock: Clock,
        *,
        poll_seconds: float = 1.0,
        sleep: Callable[[float], Awaitable[None]] = asyncio.sleep,
    ) -> None:
        self._session_factory = session_factory
        self._clock = clock
        self._poll = poll_seconds
        self._sleep = sleep
        self.positions = PositionsCommand(session_factory, clock)
        self.leaderboard = LeaderboardCommand(session_factory, clock)

    async def suggest(self, typed: str) -> list[app_commands.Choice[str]]:
        return await suggest_tickers(self._session_factory, typed)

    async def run(
        self, interaction: discord.Interaction, side: TradeSide, ticker: str, shares: str
    ) -> None:
        """`shares` as typed; a sell also takes `all`."""
        # Answering first: Discord fails a command not answered within 3 seconds.
        await interaction.response.defer(ephemeral=True, thinking=True)
        await interaction.followup.send(
            await self._answer(interaction.user.id, side, normalise_ticker(ticker), shares),
            ephemeral=True,
        )

    async def _answer(self, player_id: int, side: TradeSide, symbol: str, typed: str) -> str:
        everything = side is TradeSide.SELL and typed.strip().lower() == "all"
        count = None if everything else parse_shares(typed)
        if count is None and not everything:
            return BAD_SELL_SHARES if side is TradeSide.SELL else BAD_SHARES
        try:
            async with self._session_factory() as session:
                request_id = await PaperTradeRepository(session).request(
                    player_id, symbol, side, count, self._clock.now()
                )
                await session.commit()
        except Exception:
            logger.exception("could not store a paper trade request")
            return FAILED
        try:
            return await self._outcome(request_id)
        except Exception:
            logger.exception("could not check on paper trade request %d", request_id)
            return UNKNOWN_OUTCOME

    async def _outcome(self, request_id: int) -> str:
        """Wait for ingest to settle the request, cancelling it once its minute is up."""
        for _ in range(int(TRADE_REQUEST_WINDOW.total_seconds() / self._poll)):
            await self._sleep(self._poll)
            answer = await self._settled(request_id)
            if answer is not None:
                return answer
        async with self._session_factory() as session:
            # A no-op when ingest settled it just now; the reading below says which.
            await PaperTradeRepository(session).cancel(request_id, self._clock.now())
            await session.commit()
        return await self._settled(request_id) or UNKNOWN_OUTCOME

    async def _settled(self, request_id: int) -> str | None:
        """The answer of a settled request, or None while it is open."""
        async with self._session_factory() as session:
            repo = PaperTradeRepository(session)
            request = await repo.get(request_id)
            assert request is not None
            match request.state:
                case TradeState.REQUESTED:
                    return None
                case TradeState.WAITING:
                    return waiting_answer(request)
                case TradeState.CANCELLED:
                    # One that had begun to wait was cancelled at the open, or by the player.
                    return CANCELLED if request.opens_at is None else WAITING_CANCELLED
                case TradeState.REFUSED:
                    return refused_text(request)
                case TradeState.FILLED:
                    fill = await repo.fill_of(request_id)
                    assert fill is not None
                    return filled_text(fill)


def add_trade_commands(tree: app_commands.CommandTree, trades: TradeCommand) -> None:
    trade = app_commands.Group(name="trade", description="Trade with pretend money", guild_only=True)

    async def suggest(interaction: discord.Interaction, current: str) -> list[app_commands.Choice[str]]:
        return await trades.suggest(current)

    @trade.command(name="buy", description="Buy shares with pretend money")
    @app_commands.describe(ticker="A ticker symbol or a company name", shares="A whole number of shares")
    @app_commands.autocomplete(ticker=suggest)
    async def buy(interaction: discord.Interaction, ticker: str, shares: str) -> None:
        await trades.run(interaction, TradeSide.BUY, ticker, shares)

    @trade.command(name="sell", description="Sell shares you hold")
    @app_commands.describe(ticker="A ticker symbol or a company name", shares="A whole number, or all")
    @app_commands.autocomplete(ticker=suggest)
    async def sell(interaction: discord.Interaction, ticker: str, shares: str) -> None:
        await trades.run(interaction, TradeSide.SELL, ticker, shares)

    @trade.command(name="positions", description="See your account, just for you")
    async def positions(interaction: discord.Interaction) -> None:
        await trades.positions.run(interaction)

    @trade.command(name="leaderboard", description="See who is ahead, just for you")
    async def leaderboard(interaction: discord.Interaction) -> None:
        await trades.leaderboard.run(interaction)

    tree.add_command(trade)
