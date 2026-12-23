"""The ticker a member types, for every command that takes one: its spelling and its search."""

import logging

from discord import app_commands
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from rs_bot.render import suggestion_label
from rs_query import search_universe

logger = logging.getLogger(__name__)

MAX_SUGGESTIONS = 25  # Discord's own cap
NOT_TRACKED = "I don't track that."


def normalise_ticker(text: str) -> str:
    """The Universe's spelling of what a member typed: upper case, no leading `$`, and
    a class share with a dot (`BRK/B` and `BRK-B` are `BRK.B`)."""
    return text.strip().removeprefix("$").upper().replace("/", ".").replace("-", ".")


async def suggest_tickers(
    session_factory: async_sessionmaker[AsyncSession], typed: str
) -> list[app_commands.Choice[str]]:
    """The autocomplete choices for what has been typed so far; none when the search fails."""
    try:
        async with session_factory() as session:
            found = await search_universe(session, normalise_ticker(typed), typed.strip(), MAX_SUGGESTIONS)
    except Exception:
        logger.exception("could not suggest stocks")
        return []
    return [
        app_commands.Choice(name=suggestion_label(s.symbol, s.security_name), value=s.symbol)
        for s in found
    ]
