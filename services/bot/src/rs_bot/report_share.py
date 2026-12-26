"""The Share button of a private answer, the Report that holds it beside Paper trade, and the
usage record behind `/report`'s Share.

Sharing posts what the member is looking at, without building it again.
The usage record holds who and when, never which stock, and failing to write it is
logged and changes nothing the member sees.
"""

import asyncio
import logging
from collections.abc import Callable
from datetime import datetime
from typing import Any, cast

import discord
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from rs_bot.layout import PAPER_TRADE_PREFIX, shared_by_line
from rs_bot.render import Post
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


class _Sharing:
    """One private answer's Share: it works once, and a bot restart ends it. A subclass is the
    view holding the button; it says what it posts, and what the answer keeps once Share goes."""

    stop: Callable[[], None]  # the view's

    def _init_sharing(self, failed: str) -> None:
        """`failed` is what the member is told when the answer cannot be shared."""
        self._failed = failed
        self._tapped = False
        # Set by the sender: the private message holding the button.
        self.message: discord.WebhookMessage | None = None

    async def _post(self, channel: discord.abc.Messageable, shared_by: str) -> None:
        """Posts what the answer showed, `shared_by` above it."""
        raise NotImplementedError

    async def _shared(self) -> None:
        """Called once the answer has been posted."""

    def _without_share(self) -> dict[str, Any]:
        """The edit of the private answer that takes Share away: its buttons with it."""
        return {"view": None}

    async def _tap(self, interaction: discord.Interaction) -> None:
        # Checked and set with no await between, so a double tap posts once.
        if self._tapped:
            await interaction.response.defer()
            return
        self._tapped = True
        try:
            await interaction.response.edit_message(**self._without_share())
            # An ordinary message where the command was run: it shows no link back to
            # the private one.
            channel = cast(discord.abc.Messageable, interaction.channel)
            await self._post(channel, shared_by_line(interaction.user.mention))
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
            await self.message.edit(**self._without_share())
        except discord.HTTPException:  # the member may have dismissed it
            logger.info("could not remove an expired Share button", exc_info=True)


class ShareButton(_Sharing, discord.ui.View):
    """The Share button alone under a private answer."""

    def __init__(self, failed: str) -> None:
        super().__init__(timeout=SHARE_SECONDS)
        self._init_sharing(failed)

    @discord.ui.button(label="Share", style=discord.ButtonStyle.primary)
    async def share(self, interaction: discord.Interaction, button: discord.ui.Button) -> None:
        await self._tap(interaction)


async def post_shared(channel: discord.abc.Messageable, content: str | None, **message: Any) -> None:
    """Posts a shared answer, or one message of it. It pings nobody."""
    await channel.send(
        content=content,
        allowed_mentions=discord.AllowedMentions.none(),
        silent=True,  # no push or desktop notification for anyone
        **message,
    )


class ShareView(_Sharing, discord.ui.LayoutView):
    """A private Report: the post itself, with Share beside its Paper trade button. Only
    Share goes after a tap or at the timeout; the Report and Paper trade stay."""

    def __init__(self, report: Post, uses: ReportUses) -> None:
        super().__init__(timeout=SHARE_SECONDS)
        self._init_sharing(SHARE_FAILED)
        assert report.layout is not None  # a Report is a layout
        self._report = report
        self._layout = report.layout
        self._uses = uses
        # Set by the sender: the row recording the Report. It is written after the Report
        # is shown, so a quick tap waits for it.
        self.use_id: asyncio.Future[int | None] = asyncio.get_running_loop().create_future()
        self.share: discord.ui.Button = discord.ui.Button(label="Share", style=discord.ButtonStyle.primary)
        self.share.callback = self._tap  # type: ignore[method-assign]
        for item in self._layout.items(share=self.share):
            self.add_item(item)

    async def interaction_check(self, interaction: discord.Interaction) -> bool:
        # A Paper trade press is answered elsewhere, and must not put off this view's
        # expiry: Discord stops letting the message be edited.
        pressed = cast(dict[str, Any], interaction.data)
        return not pressed["custom_id"].startswith(PAPER_TRADE_PREFIX)

    def _without_share(self) -> dict[str, Any]:
        # The images go with the edit again, so the post is sure to keep showing them.
        message = self._report.message(self._layout.view())
        return {"view": message["view"], "attachments": message.get("files", [])}

    async def _post(self, channel: discord.abc.Messageable, shared_by: str) -> None:
        """Posts the Report once, as text alone when Discord refuses its graph."""

        async def send(report: Post) -> None:
            assert report.layout is not None
            await post_shared(channel, None, **report.message(report.layout.view(shared_by=shared_by)))

        # No ticker in the log: the Report was built.
        await send_with_fallback(self._report, send, refusal_log="could not share a Report with its graph")

    async def _shared(self) -> None:
        use_id = await self.use_id
        if use_id is not None:
            await self._uses.mark_shared(use_id)
