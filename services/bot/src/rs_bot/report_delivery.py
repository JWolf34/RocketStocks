"""Each posted Alert's Report, sent into its thread once: the sweep's second pass.

Per row: build the Report as of the Alert's poll, commit a sending mark, send, record. A row
found still marked sending is looked up in the thread's history first, and is not sent while
that cannot be read. A Report waits for its Alert's thread. One still unposted
`ALERT_STALE_AFTER` after the Trigger hit, or out of attempts, is given up with one Ops
ping, unless Discord is already reported failing. No failure here leaves this module, so a
Report never stops an Alert, and a new wake drops the Report in flight so it never delays
one: to the row that is a crash, which the sending mark covers.
"""

import asyncio
import logging
from collections.abc import Coroutine
from datetime import datetime, timedelta
from typing import Any, Protocol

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

# A send or a history read that hangs longer than this is a failure.
DISCORD_TIMEOUT_SECONDS = 30.0


class ReportSender(Protocol):
    """The Discord seam for Reports; `find_report` is as the Alert finds are."""

    async def send_report(self, thread_id: int, report: Report, *, alert_id: int) -> int: ...

    async def find_report(self, thread_id: int, alert_id: int, since: datetime) -> int | None: ...


def _refused(exc: discord.HTTPException) -> bool:
    """Discord turned this message down, so nothing was posted and a smaller one may go."""
    return 400 <= exc.status < 500 and exc.status != 429


class _Preempted(BaseException):
    """A new wake arrived; a BaseException so no failure handler takes it for one."""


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
        wake: asyncio.Event,
        stopping: asyncio.Event,
    ) -> None:
        self._session_factory = session_factory
        self._sender = sender
        self._clock = clock
        self._health = health
        self._max_attempts = max_attempts
        self._retries = RetryGate(clock, retry_gap)  # by Alert id
        self._counters = counters
        self._wake = wake
        self._stopping = stopping
        self._attach_files_pinged = False

    async def deliver(self) -> None:
        """Try every waiting Report in Alert order, until a wake or a stop."""
        try:
            async with self._session_factory() as session:
                pending = await ReportDeliveryRepository(session).list_undelivered(self._max_attempts)
        except Exception:
            logger.exception("could not list the waiting Reports")
            return
        for item in pending:
            if self._wake.is_set() or self._stopping.is_set():
                break
            with unit_of_work(alert_id=item.alert_id):
                if self._retries.held(item.alert_id):
                    continue
                try:
                    await self._deliver(item)
                except _Preempted:
                    break
                except Exception as exc:
                    await self._failed(item, exc)

    async def _deliver(self, item: PendingReport) -> None:
        if item.delivery is Delivery.SENDING and item.thread_id is not None:
            assert item.sending_at is not None  # a row is marked sending with its stamp
            try:
                found = await self._preemptible(self._find(item.thread_id, item.alert_id, item.sending_at))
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

        report = await self._preemptible(
            build_report(
                self._session_factory,
                item.alert.symbol,
                item.alert.triggered_at,  # the Alert's poll: nothing newer is read, however late it is sent
                counters=self._counters,
                at_alert=alert_price_field(item.alert),
                footer=report_marker(item.alert_id),
            )
        )
        async with self._session_factory() as session:
            marked = await ReportDeliveryRepository(session).mark_sending(item.alert_id)
            await session.commit()
        if not marked:
            return
        message_id, refusal = await self._preemptible(self._send(item.thread_id, report, item.alert_id))
        await self._health.report_ok(Source.DISCORD)
        await self._record(item, message_id)
        # The text went where the image did not, so a 403 is the permission to attach.
        if isinstance(refusal, discord.Forbidden) and not self._attach_files_pinged:
            self._attach_files_pinged = True
            await notify_ops(
                "The bot may not attach files, so Reports post without their charts. "
                "Give its role the Attach Files permission in the Alert channel.",
                key="attach-files",
            )

    async def _preemptible[T](self, work: Coroutine[Any, Any, T]) -> T:
        """Run `work`, dropping it if a wake comes first, since an Alert may be waiting. A stop
        lets it finish."""
        task = asyncio.create_task(work)
        woken = asyncio.create_task(self._wake.wait())
        try:
            await asyncio.wait({task, woken}, return_when=asyncio.FIRST_COMPLETED)
            if not task.done() and self._stopping.is_set():
                await asyncio.wait({task})
            if not task.done():
                raise _Preempted
            return task.result()
        finally:
            woken.cancel()
            if not task.done():
                task.cancel()
                await asyncio.wait({task})

    async def _find(self, thread_id: int, alert_id: int, since: datetime) -> int | None:
        async with asyncio.timeout(DISCORD_TIMEOUT_SECONDS):
            return await self._sender.find_report(thread_id, alert_id, since)

    async def _send(
        self, thread_id: int, report: Report, alert_id: int
    ) -> tuple[int, discord.HTTPException | None]:
        """Send the Report; if Discord refuses one with an image, send its text alone. Returns
        the message id and that refusal."""
        try:
            return await self._send_once(thread_id, report, alert_id), None
        except discord.HTTPException as exc:
            if report.image is None or not _refused(exc):
                raise
            refusal = exc
        logger.warning("Discord refused the chart (%s): posting the text alone", refusal.status)
        return await self._send_once(thread_id, report.without_chart(), alert_id), refusal

    async def _send_once(self, thread_id: int, report: Report, alert_id: int) -> int:
        async with asyncio.timeout(DISCORD_TIMEOUT_SECONDS):
            return await self._sender.send_report(thread_id, report, alert_id=alert_id)

    async def _record(self, item: PendingReport, message_id: int, sent_at: datetime | None = None) -> None:
        try:
            async with self._session_factory() as session:
                recorded = await ReportDeliveryRepository(session).mark_posted(item.alert_id, message_id, sent_at)
                await session.commit()
        except Exception:
            # It is in the thread, so this is no failed attempt: the row stays sending and
            # the history read records it.
            self._retries.hold(item.alert_id)
            logger.error("could not record the Report message_id=%d", message_id, exc_info=True)
            return
        if recorded:
            self._counters["reports_posted_total"] += 1
            logger.info("posted the Report message_id=%d", message_id)

    def _too_old(self, item: PendingReport) -> bool:
        return self._clock.now() - item.alert.triggered_at > ALERT_STALE_AFTER

    async def _report_discord(self, exc: Exception) -> None:
        # A refusal (a deleted thread, a thread-only permission) is this Report's problem and not
        # Discord failing: reported as that, the next Alert would clear it and it would flap.
        if not (isinstance(exc, discord.HTTPException) and _refused(exc)):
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
