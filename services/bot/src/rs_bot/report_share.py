"""The Share button under a private answer, the buttons beside it on a Report, and the usage
record behind `/report`'s Share.

Sharing posts what the member is looking at, without building it again.
The usage record holds who and when, never which stock, and failing to write it is
logged and changes nothing the member sees.
"""

import asyncio
import logging
from datetime import datetime
from typing import Any, cast

import discord
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from rs_bot.render import Post, paper_trade_button, paper_trade_view
from rs_bot.report import send_with_fallback
from rs_persistence import ReportUseRepository

logger = logging.getLogger(__name__)

# Discord lets the private answer be edited for 15 minutes after the command.
SHARE_SECONDS = 14 * 60.0
SHARE_FAILED = "I could not share that Report here. Run /report again to retry."


class ReportUses:
    """The usage record: one row per Report `/report` showed."""

    def __init__(self, session_factory: async_sessionmaker[AsyncSession]) -> None:
        self._session_factory = session_factory

    async def record(self, discord_user_id: int, used_at: datetime) -> int | None:
        """The row's id, or None when it could not be written."""
        try:
            async with self._session_factory() as session:
                use_id = await ReportUseRepository(session).record(discord_user_id, used_at)
                await session.commit()
        except Exception:
            logger.exception("could not record a use of /report")
            return None
        return use_id

    async def mark_shared(self, use_id: int) -> None:
        try:
            async with self._session_factory() as session:
                await ReportUseRepository(session).mark_shared(use_id)
                await session.commit()
        except Exception:
            logger.exception("could not record that a Report was shared")


class ShareButton(discord.ui.View):
    """One private answer's Share button. It works once; a bot restart ends it. A subclass
    says what it posts, and what stays under the answer once Share goes."""

    def __init__(self, failed: str) -> None:
        """`failed` is what the member is told when the answer cannot be shared."""
        super().__init__(timeout=SHARE_SECONDS)
        self._failed = failed
        self._tapped = False
        # Set by the sender: the private message holding the button.
        self.message: discord.WebhookMessage | None = None

    async def _post(self, channel: discord.abc.Messageable, content: str) -> None:
        """Posts what the answer showed, `content` above it."""
        raise NotImplementedError

    async def _shared(self) -> None:
        """Called once the answer has been posted."""

    def _left(self) -> discord.ui.View | None:
        """What the private answer keeps once Share goes: nothing, unless a subclass says."""
        return None

    @discord.ui.button(label="Share", style=discord.ButtonStyle.primary)
    async def share(self, interaction: discord.Interaction, button: discord.ui.Button) -> None:
        # Checked and set with no await between, so a double tap posts once.
        if self._tapped:
            await interaction.response.defer()
            return
        self._tapped = True
        try:
            await interaction.response.edit_message(view=self._left())
            # An ordinary message where the command was run: it shows no link back to
            # the private one.
            channel = cast(discord.abc.Messageable, interaction.channel)
            await self._post(channel, f"Shared by {interaction.user.mention}")
        except Exception:
            logger.exception("could not share a private answer")  # it was built, so no ticker
            await interaction.followup.send(self._failed, ephemeral=True)
        else:
            await self._shared()
        finally:
            self.stop()

    async def on_timeout(self) -> None:
        if self._tapped or self.message is None:
            return
        try:
            await self.message.edit(view=self._left())
        except discord.HTTPException:  # the member may have dismissed it
            logger.info("could not remove an expired Share button", exc_info=True)


async def post_shared(channel: discord.abc.Messageable, content: str | None, **message: Any) -> None:
    """Posts a shared answer, or one message of it. It pings nobody."""
    await channel.send(
        content=content,
        allowed_mentions=discord.AllowedMentions.none(),
        silent=True,  # no push or desktop notification for anyone
        **message,
    )


class ShareView(ShareButton):
    """One private Report's buttons: Share, and Paper trade, which stays when Share goes."""

    def __init__(self, report: Post, uses: ReportUses) -> None:
        super().__init__(SHARE_FAILED)
        self._report = report
        self._uses = uses
        # Set by the sender: the row recording the Report. It is written after the Report
        # is shown, so a quick tap waits for it.
        self.use_id: asyncio.Future[int | None] = asyncio.get_running_loop().create_future()
        assert report.paper_trade is not None  # a Report names its stock
        self._symbol = report.paper_trade
        self._paper_trade = paper_trade_button(self._symbol)
        self.add_item(self._paper_trade)  # after Share, which the base class declares

    async def interaction_check(self, interaction: discord.Interaction) -> bool:
        # A Paper trade press is answered elsewhere, and must not put off this view's
        # expiry: Discord stops letting the message be edited.
        pressed = cast(dict[str, Any], interaction.data)
        return pressed["custom_id"] != self._paper_trade.custom_id

    def _left(self) -> discord.ui.View:
        return paper_trade_view(self._symbol)

    async def _post(self, channel: discord.abc.Messageable, content: str) -> None:
        """Posts the Report once, as text alone when Discord refuses its chart."""

        async def send(report: Post) -> None:
            await post_shared(channel, content, **report.message())

        # No ticker in the log: the Report was built.
        await send_with_fallback(self._report, send, refusal_log="could not share a Report with its chart")

    async def _shared(self) -> None:
        use_id = await self.use_id
        if use_id is not None:
            await self._uses.mark_shared(use_id)
