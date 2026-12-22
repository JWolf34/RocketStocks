"""Each posted Alert's Report, sent into its thread once: the sweep's second pass.

Per row: build the Report as of the Alert's poll, commit a sending mark, send, record. A row
found still marked sending is looked up in the thread's history first, and is not sent while
that cannot be read. A Report waits for its Alert's thread. One still unposted
`ALERT_STALE_AFTER` after the Trigger hit, or out of attempts, is given up with one Ops
ping, unless Discord is already reported failing. No failure here leaves this module, so a
Report never stops an Alert.
"""

import asyncio
import logging
from collections.abc import Callable
from datetime import datetime, timedelta
from typing import Protocol

import discord
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from rs_bot.discord_sender import report_discord_health
from rs_bot.render import alert_price_field, report_marker
from rs_bot.report import Report, build_report
from rs_bot.retry_gate import RetryGate
from rs_domain import ALERT_STALE_AFTER, Clock, Delivery
from rs_observability import HealthTracker, Source, notify_ops, unit_of_work
from rs_persistence import PendingReport, ReportDeliveryRepository

logger = logging.getLogger(__name__)

# A send or a history read that hangs longer than this is a failure: Alerts wait behind it.
DISCORD_TIMEOUT_SECONDS = 30.0


class ReportSender(Protocol):
    """The Discord seam for Reports; `find_report` is as the Alert finds are."""

    async def send_report(self, thread_id: int, report: Report, *, alert_id: int) -> int: ...

    async def find_report(self, thread_id: int, alert_id: int, since: datetime) -> int | None: ...


def _refused(exc: discord.HTTPException) -> bool:
    """Discord turned this message down, so nothing was posted and a smaller one may go."""
    return 400 <= exc.status < 500 and exc.status != 429


class ReportDelivery:
    def __init__(
        self,
        session_factory: async_sessionmaker[AsyncSession],
        sender: ReportSender,
        *,
        clock: Clock,
        health: HealthTracker,
        max_attempts: int,
        retry_gap: timedelta,
        counters: dict[str, int],
    ) -> None:
        self._session_factory = session_factory
        self._sender = sender
        self._clock = clock
        self._health = health
        self._max_attempts = max_attempts
        self._retries = RetryGate(clock, retry_gap)  # by Alert id
        self._counters = counters
        self._attach_files_pinged = False

    async def deliver(self, stop: Callable[[], bool]) -> None:
        """Try every waiting Report in Alert order until `stop` says to."""
        try:
            async with self._session_factory() as session:
                pending = await ReportDeliveryRepository(session).list_undelivered(self._max_attempts)
        except Exception:
            logger.exception("could not list the waiting Reports")
            return
        for item in pending:
            if stop():
                break
            with unit_of_work(alert_id=item.alert_id):
                if self._retries.held(item.alert_id):
                    continue
                try:
                    await self._deliver(item)
                except Exception as exc:
                    await self._failed(item, exc)

    async def _deliver(self, item: PendingReport) -> None:
        if item.delivery is Delivery.SENDING and item.thread_id is not None:
            assert item.sending_at is not None  # a row is marked sending with its stamp
            try:
                async with asyncio.timeout(DISCORD_TIMEOUT_SECONDS):
                    found = await self._sender.find_report(item.thread_id, item.alert_id, item.sending_at)
            except Exception as exc:
                # It may have posted, so it is not sent; past the limit it is given up.
                await self._report_discord(exc)
                logger.error("could not read history to check the Report - not posting it", exc_info=True)
                if self._too_old(item):
                    await self._give_up_stale(item)
                else:
                    self._retries.hold(item.alert_id)
                return
            if found is not None:
                logger.warning("the Report was sent and never recorded: recording message_id=%d", found)
                await self._record(item, found, discord.utils.snowflake_time(found))
                return

        if self._too_old(item):
            await self._give_up_stale(item)
            return
        if item.thread_id is None:
            return  # waits for the thread

        report = await build_report(
            self._session_factory,
            item.alert.symbol,
            item.alert.triggered_at,  # the Alert's poll: nothing newer is read, however late it is sent
            at_alert=alert_price_field(item.alert),
            footer=report_marker(item.alert_id),
        )
        async with self._session_factory() as session:
            marked = await ReportDeliveryRepository(session).mark_sending(item.alert_id)
            await session.commit()
        if not marked:
            return
        message_id = await self._send(item.thread_id, report, item.alert_id)
        await self._health.report_ok(Source.DISCORD)
        await self._record(item, message_id)

    async def _send(self, thread_id: int, report: Report, alert_id: int) -> int:
        """Send the Report; if Discord refuses one with an image, send its text alone."""
        async with asyncio.timeout(DISCORD_TIMEOUT_SECONDS):
            try:
                return await self._sender.send_report(thread_id, report, alert_id=alert_id)
            except discord.HTTPException as exc:
                if report.image is None or not _refused(exc):
                    raise
                refusal = exc
            logger.warning("Discord refused the chart (%s): posting the text alone", refusal.status)
            message_id = await self._sender.send_report(thread_id, report.without_image(), alert_id=alert_id)
        # The text went where the image did not, so a 403 is the permission to attach.
        if isinstance(refusal, discord.Forbidden) and not self._attach_files_pinged:
            self._attach_files_pinged = True
            await notify_ops(
                "The bot may not attach files, so Reports post without their charts. "
                "Give its role the Attach Files permission in the Alert channel.",
                key="attach-files",
            )
        return message_id

    async def _record(self, item: PendingReport, message_id: int, sent_at: datetime | None = None) -> None:
        async with self._session_factory() as session:
            recorded = await ReportDeliveryRepository(session).mark_posted(item.alert_id, message_id, sent_at)
            await session.commit()
        if recorded:
            self._counters["reports_posted_total"] += 1
            logger.info("posted the Report message_id=%d", message_id)

    def _too_old(self, item: PendingReport) -> bool:
        return self._clock.now() - item.alert.triggered_at > ALERT_STALE_AFTER

    async def _report_discord(self, exc: Exception) -> None:
        # A thread someone deleted is this Report's problem, not Discord failing.
        if not isinstance(exc, discord.NotFound):
            await report_discord_health(self._health, exc)

    async def _give_up_stale(self, item: PendingReport) -> None:
        async with self._session_factory() as session:
            settled = await ReportDeliveryRepository(session).mark_stale(item.alert_id)
            await session.commit()
        if settled:
            await self._given_up(item, "it was still unposted an hour after the Trigger hit")

    async def _failed(self, item: PendingReport, exc: Exception) -> None:
        """Count one failed attempt, whatever failed; give the Report up at the cap."""
        self._retries.hold(item.alert_id)
        self._counters["report_failures_total"] += 1
        logger.error("the Report on %s failed", item.alert.symbol, exc_info=exc)
        try:
            await self._report_discord(exc)
            async with self._session_factory() as session:
                attempts = await ReportDeliveryRepository(session).increment_post_attempts(item.alert_id)
                await session.commit()
            if attempts is not None and attempts >= self._max_attempts:
                await self._given_up(item, f"it failed {attempts} times")
        except Exception:
            logger.exception("could not record the failed Report")

    async def _given_up(self, item: PendingReport, why: str) -> None:
        self._counters["reports_abandoned_total"] += 1
        logger.warning("gave up the Report on %s: %s", item.alert.symbol, why)
        # One cause, one ping: a failing Discord has its own.
        if not self._health.is_failing(Source.DISCORD):
            await notify_ops(
                f"The Report for Alert #{item.alert_id} {item.alert.symbol} was given up: {why}. "
                "The Alert itself is posted. See the bot logs.",
                key=f"report-given-up:{item.alert_id}",
            )
