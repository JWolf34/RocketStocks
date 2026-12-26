"""The single posting path: one worker waits on (wake event
OR the sweep interval), then drains every undelivered Alert and reply in id order.
NOTIFY never posts - the LISTEN loop only sets the wake event, so the correctness
mechanism (cursor sweep) runs on every post and cannot rot unnoticed.

New Alerts post to the channel chosen with `/setup channels`, read with each use. While there
is none the bot can post in (none chosen, deleted, or a permission missing), they wait without
using an attempt, and Ops is pinged once, and once more when there is one again. A Discord
outage is not that: sends are tried, and fail, as below. Replies and Reports go to their
Alert's thread whatever is chosen now.

Per row: read track record and an Alert's or reply's facts and graph, render, commit a sending
mark (with an Alert's channel), send with the row id as the nonce, record the message id,
commit. A crash inside the send-to-record gap leaves the
row marked sending, so the next sweep looks the bot's own message for that row up in the
stored channel's (an Alert's) or the thread's (a reply's) recent history before it sends
anything: found means record it, not found means send, and a failed read means do not
post and send an Ops ping. Delivery therefore does not post twice.

A row older than `ALERT_STALE_AFTER` at send time, measured from its hit time, is recorded as
stale and not posted. A send failure is ERROR-logged with the full payload, counted in
`post_attempts` and skipped (the row stays marked sending, so the retry checks history
first); at `max_attempts` the row is failed-to-post: it leaves the sweep and the operator
is told once, unless Discord itself is already reported failing.

Strict id-order posting is a normal-operation property, not a failure-mode
guarantee: a skipped poison row posts after its younger siblings once it
heals.

A post whose images Discord refuses goes once more without them, in the same attempt.

The Reports owed to Alerts' threads go last (`report_delivery`): every waiting Alert and
reply is tried first, and a new wake drops the Report pass so the new Alert goes first.
"""

import asyncio
import logging
from collections.abc import Callable, Sequence
from contextlib import suppress
from datetime import datetime, timedelta
from typing import Protocol

import discord
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from rs_analysis.past_hits import hit_kind
from rs_bot.alert_facts import AlertFacts, read_alert_facts, read_volume_facts
from rs_bot.counters import new_counters
from rs_bot.discord_sender import report_discord_health
from rs_bot.graphs import (
    alert_sizes_graph,
    popularity_graphs,
    reply_graph,
    volume_graphs,
)
from rs_bot.layout import PostImage
from rs_bot.pings import GuildRoles, GuildUnavailable
from rs_bot.render import Post, ReplyFacts, render, render_generic, render_reply
from rs_bot.report import (
    AttachFilesPing,
    read_reply_facts,
    refused,
    report_unless_refused,
    send_with_fallback,
)
from rs_bot.report_delivery import ReportDelivery, ReportSender
from rs_bot.retry_gate import RetryGate
from rs_bot.triggers import TRIGGER_LABELS
from rs_domain import (
    ALERT_STALE_AFTER,
    POPULARITY_SURGE,
    VOLUME_SURGE,
    Alert,
    Clock,
    Delivery,
    EscalationPayload,
    PopularitySurgePayload,
    TrackRecord,
    TradingCalendar,
    VolumeSurgeFigures,
    VolumeSurgePayload,
    fired_rules,
)
from rs_observability import HealthTracker, Source, notify_ops, unit_of_work
from rs_persistence import (
    ALERT_CHANNEL,
    AlertDelivery,
    AlertRepository,
    ChannelSettingRepository,
    PendingAlert,
    TriggerRoleRepository,
)
from rs_query import track_records

logger = logging.getLogger(__name__)

class AlertSender(ReportSender, Protocol):
    """The Discord seam: tests fake this; the daemon backs it with the gateway client. An
    Alert's channel is given with each call. Sends return the Discord message id (an Alert's
    `role_ids` are the roles it pings; a reply pings nobody); a `find` returns the bot's own
    message for a row sent at or after `since`, None when there is none, and raises when the
    history cannot be read. `channel_problem` says why Alerts cannot post in a channel, None
    when they can, and raises when that cannot be told."""

    async def channel_problem(self, channel_id: int) -> str | None: ...

    async def send_alert(self, post: Post, *, channel_id: int, nonce: int, role_ids: Sequence[int] = ()) -> int: ...

    async def send_reply(self, thread_id: int, post: Post, *, nonce: int) -> int: ...

    async def open_thread(self, message_id: int, name: str, *, channel_id: int) -> int: ...

    async def find_alert(self, row_id: int, since: datetime, *, channel_id: int) -> int | None: ...

    async def find_reply(self, thread_id: int, row_id: int, since: datetime) -> int | None: ...


class SweepWorker:
    def __init__(
        self,
        session_factory: async_sessionmaker[AsyncSession],
        sender: AlertSender,
        *,
        clock: Clock,
        sweep_seconds: float,
        health: HealthTracker,
        max_attempts: int = 5,
        retry_gap_seconds: float | None = None,
        counters: dict[str, int] | None = None,
        roles_in: Callable[[int], GuildRoles] | None = None,
        calendar: TradingCalendar,
    ) -> None:
        self._session_factory = session_factory
        self._sender = sender
        self._clock = clock
        self._health = health
        self._calendar = calendar
        self._sweep_seconds = sweep_seconds
        self._max_attempts = max_attempts
        retry_gap = timedelta(seconds=sweep_seconds if retry_gap_seconds is None else retry_gap_seconds)
        # The roles of a channel's server, to ping the one mapped to an Alert's Trigger; None
        # pings nobody.
        self._roles_in = roles_in
        # Whether Ops has been told there is no usable Alert channel, and not yet that there is.
        self._channel_lost = False
        # Channels this sweep has found unusable, so it asks about each only once.
        self._unusable: set[int] = set()
        self.counters = counters if counters is not None else new_counters()
        self._retries = RetryGate(clock, retry_gap)  # by alert id
        # Rows whose unreadable history already pinged the operator (one ping per row).
        self._unreadable_pinged: set[int] = set()
        # Set by the LISTEN loop on NOTIFY and on every (re)connect - so
        # "sweep on reconnect" is not a special case.
        self.wake = asyncio.Event()
        self._stopping = asyncio.Event()
        self._attach_files = AttachFilesPing()
        self._reports = ReportDelivery(
            session_factory,
            sender,
            clock=clock,
            health=health,
            max_attempts=max_attempts,
            retry_gap=retry_gap,
            counters=self.counters,
            wake=self.wake,
            stopping=self._stopping,
            calendar=calendar,
            attach_files=self._attach_files,
        )

    def request_stop(self) -> None:
        """Graceful shutdown: finish the in-flight post, then return. Rows not
        yet reached stay undelivered - the next start's initial sweep reconciles
        them (a row marked sending is checked against history, not re-sent blindly)."""
        self._stopping.set()
        self.wake.set()

    async def run(self) -> None:
        await self.sweep()  # unconditional initial sweep
        while not self._stopping.is_set():
            with suppress(TimeoutError):
                await asyncio.wait_for(self.wake.wait(), timeout=self._sweep_seconds)
            self.wake.clear()
            if self._stopping.is_set():
                break
            await self.sweep()

    async def _track_record(
        self,
        session: AsyncSession,
        item: PendingAlert,
        cache: dict[tuple[str, str, str], tuple[list[TrackRecord], bool]],
    ) -> tuple[list[TrackRecord], bool]:
        """(track record rows, read failed), read once per rule version and kind per sweep.
        A reply shows none."""
        alert = item.alert
        if alert.reply_to is not None or alert.rule_version is None or alert.trigger not in TRIGGER_LABELS:
            return [], False
        kind = hit_kind(alert.trigger, fired_rules(alert.payload))
        key = (alert.trigger, alert.rule_version, kind)
        if key not in cache:
            try:
                cache[key] = (await track_records(session, *key), False)
            except Exception:
                logger.exception("track record read failed for %s v%s %s", *key)
                await session.rollback()
                cache[key] = ([], True)
        return cache[key]

    async def _alert_parts(
        self, alert: Alert, track_record: Sequence[TrackRecord]
    ) -> tuple[AlertFacts | None, Sequence[PostImage | str | None], PostImage | str | None]:
        """What an Alert shows beyond its payload, its graphs (the main one, its Activity row's
        and its Price response row's) and its Track record row's graph. None of them for a
        payload that does not parse, which the render handles."""
        none = (None, (None, None, None), None)
        popularity = volume = None
        try:
            if alert.trigger == POPULARITY_SURGE:
                popularity = PopularitySurgePayload.model_validate(alert.payload)
            elif alert.trigger == VOLUME_SURGE:
                volume = VolumeSurgePayload.model_validate(alert.payload)
        except ValueError:
            return none
        if popularity is not None:
            return await asyncio.gather(
                read_alert_facts(
                    self._session_factory, alert.symbol, popularity, self._calendar, counters=self.counters
                ),
                popularity_graphs(
                    self._session_factory,
                    alert.symbol,
                    popularity.polled_at,
                    self._calendar,
                    counters=self.counters,
                ),
                alert_sizes_graph(track_record, alert.symbol, popularity.polled_at, counters=self.counters),
            )
        if volume is not None:
            figures = volume.figures
            return await asyncio.gather(
                read_volume_facts(
                    self._session_factory, alert.symbol, figures, self._calendar, counters=self.counters
                ),
                volume_graphs(
                    self._session_factory,
                    alert.symbol,
                    figures.polled_at,
                    self._calendar,
                    counters=self.counters,
                ),
                alert_sizes_graph(track_record, alert.symbol, figures.polled_at, counters=self.counters),
            )
        return none

    async def _reply_parts(self, alert: Alert) -> tuple[ReplyFacts | None, PostImage | str | None]:
        """What a reply shows beyond its payload, and its row's graph; neither for another
        Trigger or a payload that does not parse, which the render handles."""
        if alert.trigger not in TRIGGER_LABELS:
            return None, None
        try:
            payload = EscalationPayload.model_validate(alert.payload)
        except ValueError:
            return None, None
        return await asyncio.gather(
            read_reply_facts(
                self._session_factory,
                alert.symbol,
                payload.polled_at,
                calendar=self._calendar,
                # A Volume surge reply quotes the price it was judged on.
                price=not isinstance(payload.figures, VolumeSurgeFigures),
                counters=self.counters,
            ),
            reply_graph(
                self._session_factory,
                alert.trigger,
                alert.symbol,
                payload.polled_at,
                self._calendar,
                counters=self.counters,
            ),
        )

    async def sweep(self) -> None:
        """One drain pass over the cursor: every row still pending or sending, id
        order, no LIMIT - the sweep drains fully."""
        self.counters["sweeps_total"] += 1
        self._unusable.clear()
        async with self._session_factory() as session:
            # Looked at with nothing waiting too, so Ops hears before an Alert is due.
            await self._usable_channel(session)
            repo = AlertRepository(session)
            pending = await repo.list_undelivered(self._max_attempts)
            track_record_cache: dict[tuple[str, str, str], tuple[list[TrackRecord], bool]] = {}
            for item in pending:
                if self._stopping.is_set():
                    break
                # One posting attempt = one unit of work: discord.py's
                # retry internals log inside it and group under the alert.
                # alert_id is the cross-service join key (ingest's insert log
                # carries the same field).
                with unit_of_work(alert_id=item.id):
                    if self._retries.held(item.id):
                        continue  # failed moments ago; a NOTIFY burst must not burn the cap
                    await self._deliver(session, repo, item, track_record_cache)
            await self._thread_stragglers(session, repo)
        # Last, and dropped on a new wake, so a Report never holds an Alert up.
        before = dict(self.counters)
        await self._reports.deliver()
        if pending or self.counters != before:
            logger.info("counters: %s", self.counters)

    async def _deliver(
        self,
        session: AsyncSession,
        repo: AlertRepository,
        item: PendingAlert,
        track_record_cache: dict[tuple[str, str, str], tuple[list[TrackRecord], bool]],
    ) -> None:
        alert = item.alert
        # A reply goes where its Alert stands now, which may have changed earlier this sweep.
        parent = None if alert.reply_to is None else await repo.delivery_of(alert.reply_to)
        if item.delivery is Delivery.SENDING:
            # An Alert's own channel; a reply is looked for in its thread.
            channel_id = None
            if alert.reply_to is None:
                channel_id = await self._channel_of(session, item.channel_id)
                if channel_id is None:
                    return  # none stored and none chosen: there is nowhere to check yet
            try:
                found = await self._find(item, parent, channel_id)
            except Exception as exc:
                await self._history_unreadable(item, exc)
                return
            if found is not None:
                logger.warning(
                    "alert id=%d was sent before the last stop and never recorded: "
                    "recording message_id=%d instead of sending again",
                    item.id,
                    found,
                )
                self.counters["posts_reconciled_total"] += 1
                if item.channel_id is None and alert.reply_to is None:
                    # Now known to be where it is; committed with the record below.
                    await repo.mark_sending(item.id, channel_id)
                # The message's own creation time is when it was posted, however late this record is.
                await self._record_posted(
                    session,
                    repo,
                    item,
                    found,
                    channel_id=channel_id,
                    sent_at=discord.utils.snowflake_time(found),
                )
                return

        if self._clock.now() - alert.triggered_at > ALERT_STALE_AFTER:
            await self._record_stale(session, repo, item, "older than the stale limit")
            return

        if alert.reply_to is not None:
            if parent is None or parent.delivery is Delivery.STALE:
                await self._record_stale(session, repo, item, "its Alert was not posted")
                return
            if parent.delivery is not Delivery.POSTED:
                return  # waits for its Alert, which posts first in id order
            if parent.message_id is None:
                await self._record_stale(session, repo, item, "its Alert has no stored message")
                return
            channel_id = await self._channel_of(session, parent.channel_id)
            if channel_id is None and parent.thread_id is None:
                return  # its Alert's channel is not known, so no thread can be opened yet
        else:
            channel_id = await self._usable_channel(session)
            if channel_id is None:
                return  # waits for a channel, using no attempt

        try:
            role_ids, missing_role = await self._role_pings(session, alert, channel_id)
        except GuildUnavailable:
            # Not a deleted role: wait for the server to be known rather than post without the ping.
            self._retries.hold(item.id)
            logger.warning("server unknown to the gateway - alert id=%d waits to be pinged", item.id)
            return
        track_record, track_record_failed = await self._track_record(session, item, track_record_cache)
        if item.post_attempts + 1 >= self._max_attempts:
            # Last try: the plain embed cannot be rejected for its shape.
            post = render_generic(item)
        elif alert.reply_to is not None:
            reply_facts, row_graph = await self._reply_parts(alert)
            post = render_reply(item, reply_facts, row_graph)
        else:
            facts, (graph, activity_graph, price_graph), record_graph = await self._alert_parts(alert, track_record)
            post = render(
                item,
                track_record,
                track_record_failed=track_record_failed,
                facts=facts,
                graph=graph,
                activity_graph=activity_graph,
                price_graph=price_graph,
                record_graph=record_graph,
            )
        try:
            message_id, refusal = await self._post(session, repo, item, post, parent, role_ids, channel_id)
        except Exception as exc:
            if alert.reply_to is None and channel_id is not None and await self._refused_by_channel(channel_id, exc):
                await repo.mark_unsent(item.id)
                await session.commit()
                return
            await self._send_failed(session, repo, item, exc)
            return
        if message_id is None:
            return  # settled meanwhile; nothing was sent
        await self._health.report_ok(Source.DISCORD)
        await self._record_posted(session, repo, item, message_id, channel_id=channel_id)
        await self._attach_files.after(refusal)
        if missing_role is not None:
            await notify_ops(
                f"Alert #{item.id} {alert.symbol} {alert.trigger} posted without its role ping: "
                f"the role mapped to {alert.trigger} (id {missing_role}) no longer exists. "
                "Map it again with /setup roles add.",
                key=f"role-missing:{alert.trigger}:{missing_role}",
            )

    async def _chosen_channel(self, session: AsyncSession) -> int | None:
        setting = await ChannelSettingRepository(session).get(ALERT_CHANNEL)
        return None if setting is None else setting.channel_id

    async def _channel_of(self, session: AsyncSession, stored: int | None) -> int | None:
        """The channel an Alert was sent to; the chosen one for an Alert with none stored."""
        return await self._chosen_channel(session) if stored is None else stored

    async def _usable_channel(self, session: AsyncSession) -> int | None:
        """Where a new Alert may go now, or None when it must wait for a channel. Ops is told
        when that starts and when it ends."""
        channel_id = await self._chosen_channel(session)
        if channel_id is None:
            await self._no_channel("none is chosen")
            return None
        if channel_id in self._unusable:
            return None
        try:
            problem = await self._sender.channel_problem(channel_id)
        except Exception:
            # Not known to be unusable, so it is tried, and an outage fails as any send does.
            logger.warning("could not check the Alert channel %d", channel_id, exc_info=True)
            return channel_id
        if problem is not None:
            await self._channel_unusable(channel_id, problem)
            return None
        if self._channel_lost:
            self._channel_lost = False
            logger.info("the Alert channel %d is usable", channel_id)
            await notify_ops(f"The Alert channel is usable: Alerts post to channel {channel_id}.")
        return channel_id

    async def _channel_unusable(self, channel_id: int, problem: str) -> None:
        self._unusable.add(channel_id)
        await self._no_channel(f"in channel {channel_id}, {problem}")

    async def _no_channel(self, why: str) -> None:
        if self._channel_lost:
            return
        self._channel_lost = True
        logger.warning("no usable Alert channel: %s", why)
        await notify_ops(
            f"No usable Alert channel: {why}. Alerts wait until one is chosen with /setup channels add "
            "or the channel is fixed, and any over an hour old are not posted."
        )

    async def _refused_by_channel(self, channel_id: int, exc: Exception) -> bool:
        """Whether an Alert's send failed because the bot may not post in the channel, and not
        because Discord is failing or would not take this one message."""
        if not (isinstance(exc, discord.HTTPException) and refused(exc)):
            return False
        if isinstance(exc, discord.NotFound):
            await self._channel_unusable(channel_id, "it no longer exists")
            return True
        try:
            problem = await self._sender.channel_problem(channel_id)
        except Exception:
            logger.warning("could not check the Alert channel %d", channel_id, exc_info=True)
            return False
        if problem is None:
            return False
        await self._channel_unusable(channel_id, problem)
        return True

    async def _role_pings(
        self, session: AsyncSession, alert: Alert, channel_id: int | None
    ) -> tuple[Sequence[int], int | None]:
        """(the roles this Alert pings, the id of its mapped role when that no longer exists).
        A reply pings nobody."""
        if self._roles_in is None or alert.reply_to is not None:
            return (), None
        role_id = await TriggerRoleRepository(session).get(alert.trigger)
        if role_id is None:
            return (), None
        assert channel_id is not None  # an Alert is only rendered for a channel
        if self._roles_in(channel_id).role(role_id) is None:
            return (), role_id
        return (role_id,), None

    async def _post(
        self,
        session: AsyncSession,
        repo: AlertRepository,
        item: PendingAlert,
        post: Post,
        parent: AlertDelivery | None,
        role_ids: Sequence[int],
        channel_id: int | None,
    ) -> tuple[int | None, discord.HTTPException | None]:
        """Mark the row sending, commit the mark, then send (an Alert to `channel_id`, a reply
        to its Alert's thread); returns the Discord message id and the refusal of its images,
        when it went without them."""
        alert = item.alert
        thread_id = None
        if alert.reply_to is not None:
            assert parent is not None and parent.message_id is not None  # checked by the caller
            thread_id = parent.thread_id
            if thread_id is None:
                assert channel_id is not None  # checked by the caller
                thread_id = await self._sender.open_thread(
                    parent.message_id, _thread_name(alert.symbol, alert.reply_to), channel_id=channel_id
                )
                await repo.set_thread(alert.reply_to, thread_id)
                await session.commit()
        if not await repo.mark_sending(item.id, channel_id if thread_id is None else None):
            return None, None
        await session.commit()  # the evidence a crash between send and record leaves

        async def send(shown: Post) -> int:
            if thread_id is None:
                assert channel_id is not None  # an Alert waits until there is one
                return await self._sender.send_alert(shown, channel_id=channel_id, nonce=item.id, role_ids=role_ids)
            return await self._sender.send_reply(thread_id, shown, nonce=item.id)

        return await send_with_fallback(post, send, refusal_log=f"Discord refused the images of alert id={item.id}")

    async def _find(
        self, item: PendingAlert, parent: AlertDelivery | None, channel_id: int | None
    ) -> int | None:
        """The bot's own message for a row marked sending, or None when it was never sent."""
        assert item.sending_at is not None  # a row is marked sending with its stamp
        if item.alert.reply_to is None:
            assert channel_id is not None  # checked by the caller
            try:
                return await self._sender.find_alert(item.id, item.sending_at, channel_id=channel_id)
            except discord.NotFound:
                # The channel is gone and any message with it, so there is nothing to post twice.
                logger.warning("channel %d of alert id=%d no longer exists", channel_id, item.id)
                return None
        if parent is None or parent.thread_id is None:
            return None  # a reply is only ever sent once its Alert has a thread
        return await self._sender.find_reply(parent.thread_id, item.id, item.sending_at)

    async def _record_posted(
        self,
        session: AsyncSession,
        repo: AlertRepository,
        item: PendingAlert,
        message_id: int,
        *,
        channel_id: int | None,
        sent_at: datetime | None = None,
    ) -> None:
        posted_at = await repo.mark_posted(item.id, message_id, sent_at)
        await session.commit()  # per-row commit: a crash after this leaves nothing to reconcile
        self.counters["discord_posts_total"] += 1
        if posted_at is None:
            logger.warning(
                "alert id=%d was already settled when message_id=%d was recorded", item.id, message_id
            )
            return
        # DB-derived lag: posted_at - triggered_at, a database stamp against the hit time.
        logger.info(
            "posted alert id=%d message_id=%d lag=%.1fs",
            item.id,
            message_id,
            (posted_at - item.alert.triggered_at).total_seconds(),
        )
        if item.alert.reply_to is not None:
            return
        assert channel_id is not None  # an Alert is sent to, or found in, a channel
        await self._open_thread(session, repo, item.id, message_id, item.alert.symbol, channel_id=channel_id)

    async def _open_thread(
        self,
        session: AsyncSession,
        repo: AlertRepository,
        alert_id: int,
        message_id: int,
        symbol: str,
        *,
        channel_id: int,
    ) -> None:
        """Start the Alert's thread from its message and store it. A failure is logged and
        the next sweep tries again; the Alert is already posted either way."""
        try:
            thread_id = await self._sender.open_thread(
                message_id, _thread_name(symbol, alert_id), channel_id=channel_id
            )
        except Exception as exc:
            await report_discord_health(self._health, exc)
            self._retries.hold(alert_id)
            logger.error(
                "could not start the thread for alert id=%d message_id=%d", alert_id, message_id, exc_info=True
            )
            return
        await repo.set_thread(alert_id, thread_id)
        await session.commit()

    async def _thread_stragglers(self, session: AsyncSession, repo: AlertRepository) -> None:
        """Posted Alerts whose thread could not be started, within the stale limit."""
        for alert_id, message_id, symbol, channel_id in await repo.list_unthreaded(
            self._clock.now() - ALERT_STALE_AFTER
        ):
            if self._stopping.is_set():
                break
            with unit_of_work(alert_id=alert_id):
                if self._retries.held(alert_id):
                    continue  # failed moments ago
                channel_id = await self._channel_of(session, channel_id)
                if channel_id is None:
                    continue
                await self._open_thread(session, repo, alert_id, message_id, symbol, channel_id=channel_id)

    async def _record_stale(
        self, session: AsyncSession, repo: AlertRepository, item: PendingAlert, why: str
    ) -> None:
        await repo.mark_stale(item.id)
        await session.commit()
        self.counters["posts_stale_total"] += 1
        logger.warning(
            "alert id=%d %s %s recorded as stale, not posted (%s): triggered_at=%s",
            item.id,
            item.alert.trigger,
            item.alert.symbol,
            why,
            item.alert.triggered_at,
        )

    async def _history_unreadable(self, item: PendingAlert, exc: Exception) -> None:
        """Without the history there is no telling whether the row posted, so it is not sent."""
        # A channel or thread the bot may not read is not Discord failing: the ping below names the row.
        await report_unless_refused(self._health, exc)
        self._retries.hold(item.id)
        logger.error(
            "could not read history to check alert id=%d %s - not posting it", item.id, item.alert.symbol, exc_info=True
        )
        # One cause, one ping: Discord failing is already the Ops ping.
        if not self._health.is_failing(Source.DISCORD) and item.id not in self._unreadable_pinged:
            self._unreadable_pinged.add(item.id)
            await notify_ops(
                f"Alert #{item.id} {item.alert.symbol} {item.alert.trigger} may or may not have "
                f"posted before the last stop, and the channel history could not be read "
                f"({type(exc).__name__}). It will not be posted until it can be checked. See the bot logs.",
                key=f"history-unreadable:{item.id}",
            )

    async def _send_failed(
        self,
        session: AsyncSession,
        repo: AlertRepository,
        item: PendingAlert,
        exc: Exception,
    ) -> None:
        await report_discord_health(self._health, exc)
        self.counters["post_failures_total"] += 1
        attempts = await repo.increment_post_attempts(item.id)
        await session.commit()
        self._retries.hold(item.id)
        logger.error(
            "send failed (attempt %s of %d): alert id=%d %s %s triggered_at=%s payload=%s",
            attempts,
            self._max_attempts,
            item.id,
            item.alert.trigger,
            item.alert.symbol,
            item.alert.triggered_at,
            item.alert.payload,
            exc_info=True,
        )
        if attempts is None or attempts < self._max_attempts:
            return
        self.counters["posts_abandoned_total"] += 1
        # One cause, one ping: when Discord is failing its own ping already says so, and
        # every queued Alert would otherwise add one of its own.
        if not self._health.is_failing(Source.DISCORD):
            await notify_ops(
                f"Alert #{item.id} {item.alert.symbol} {item.alert.trigger} "
                f"failed to post after {attempts} attempts and will not be "
                "retried. It is still in the alerts table, not posted.",
                key=f"alert-post-failed:{item.id}",
            )


def _thread_name(symbol: str, alert_id: int) -> str:
    return f"{symbol} alert #{alert_id}"
