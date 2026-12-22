"""The Share button under a private Report, and the usage record behind it.

Sharing posts the finished Report the member is looking at, without building it again.
The usage record holds who and when, never which stock, and failing to write it is
logged and changes nothing the member sees.
"""

import asyncio
import logging
from datetime import datetime
from typing import cast

import discord
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from rs_bot.report import Report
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


class ShareView(discord.ui.View):
    """One Report's Share button. It works once; a bot restart ends it."""

    def __init__(self, report: Report, uses: ReportUses) -> None:
        super().__init__(timeout=SHARE_SECONDS)
        self._report = report
        self._uses = uses
        self._tapped = False
        # Set by the sender: the private message, and the row recording it. The row is
        # written after the Report is shown, so a quick tap waits for it.
        self.message: discord.WebhookMessage | None = None
        self.use_id: asyncio.Future[int | None] = asyncio.get_running_loop().create_future()

    @discord.ui.button(label="Share", style=discord.ButtonStyle.primary)
    async def share(self, interaction: discord.Interaction, button: discord.ui.Button) -> None:
        # Checked and set with no await between, so a double tap posts once.
        if self._tapped:
            await interaction.response.defer()
            return
        self._tapped = True
        try:
            await interaction.response.edit_message(view=None)
            # An ordinary message where the command was run: it shows no link back to
            # the private one.
            channel = cast(discord.abc.Messageable, interaction.channel)
            await self._post(channel, f"Shared by {interaction.user.mention}")
        except Exception:
            logger.exception("could not share a Report")  # it was built, so no ticker
            await interaction.followup.send(SHARE_FAILED, ephemeral=True)
        else:
            use_id = await self.use_id
            if use_id is not None:
                await self._uses.mark_shared(use_id)
        finally:
            self.stop()

    async def _post(self, channel: discord.abc.Messageable, content: str) -> None:
        """Posts the Report once, as text alone when Discord refuses its chart."""

        async def send(report: Report) -> None:
            await channel.send(
                content=content,
                allowed_mentions=discord.AllowedMentions.none(),
                silent=True,  # no push or desktop notification for anyone
                **report.message(),
            )

        try:
            await send(self._report)
        except discord.HTTPException as exc:
            # After a server error the post may exist, so only a refusal is sent again.
            if self._report.image is None or exc.status >= 500:
                raise
            logger.exception("could not share a Report with its chart; trying the text alone")  # no ticker
            await send(self._report.without_chart())

    async def on_timeout(self) -> None:
        if self._tapped or self.message is None:
            return
        try:
            await self.message.edit(view=None)
        except discord.HTTPException:  # the member may have dismissed it
            logger.info("could not remove an expired Share button", exc_info=True)
