"""Entry point: `python -m rs_bot`.

Lifecycle contract: continuous daemon - connect Discord → resolve the
alert channel (unresolvable/no-permission → loud exit 1) → start LISTEN →
unconditional initial sweep → run until SIGTERM (graceful: finish the
in-flight post, exit 0).

Failure modes: DB down at startup = loud exit (the initial sweep is
crash-loud); LISTEN drop = backoff reconnect + recovery sweep (ListenLoop);
Discord outage = sends fail, rows stay queued (a row marked sending is checked
against channel history before it is sent again), the periodic sweep self-heals after
discord.py resumes. A dead sweep worker or a fatally dead
gateway exits 1 loudly - this daemon never limps on silently.
"""

import asyncio
import contextlib
import logging
import signal
import sys

import discord
from discord import app_commands
from pydantic import ValidationError

from rs_bot.channels import ChannelSettings
from rs_bot.commands import register_commands
from rs_bot.counters import new_counters
from rs_bot.discord_sender import ChannelSender
from rs_bot.fill_delivery import DiscordFillSender, FillDelivery
from rs_bot.listener import ListenLoop
from rs_bot.notice_delivery import DiscordNoticeSender, NoticeDelivery
from rs_bot.pings import DiscordGuildRoles, PingRoles
from rs_bot.posting import PostingSettings
from rs_bot.report_command import ReportCommand
from rs_bot.schwab_auth import SchwabAuthFlow
from rs_bot.settings import BotSettings
from rs_bot.sweep import SweepWorker
from rs_bot.token_notices import TokenAgeNotifier
from rs_bot.trade import TradeCommand
from rs_domain import SystemClock
from rs_observability import (
    DictCounterCollector,
    HealthTracker,
    configure_logging,
    install_excepthooks,
    log_version,
    start_metrics_server,
)
from rs_persistence import (
    FILL_NOTIFY_CHANNEL,
    NOTICE_NOTIFY_CHANNEL,
    NOTIFY_CHANNEL,
    build_engine,
    build_session_factory,
    psycopg_conninfo,
)
from rs_sources.calendar import ExchangeCalendar

logger = logging.getLogger(__name__)

# Bounds only the lost-NOTIFY tail - 20% of one bar.
SWEEP_SECONDS = 60.0
# Failed sends allowed per alert before it is abandoned and ops is told.
POST_MAX_ATTEMPTS = 5


class AdminDirectMessenger:
    """DMs the admin user, or the application's owner when none is configured."""

    def __init__(self, client: discord.Client, admin_user_id: int | None) -> None:
        self._client = client
        self._admin_user_id = admin_user_id

    async def send_dm(self, text: str) -> None:
        if self._admin_user_id is not None:
            user = await self._client.fetch_user(self._admin_user_id)
        else:
            user = (await self._client.application_info()).owner
        await user.send(text)


async def run_bot(settings: BotSettings) -> int:
    install_excepthooks()  # the asyncio half - needs asyncio.run()'s loop
    engine = build_engine(settings.rs_db_url)
    counters = new_counters()
    # Default intents only - no privileged intents.
    client = discord.Client(intents=discord.Intents.default())
    tree = app_commands.CommandTree(client)
    listen_task = sweep_task = gateway_task = notice_task = metrics_server = None
    fill_listen_task = fill_task = dm_listen_task = dm_task = None
    try:
        # :9091 side-port, up before Discord so a wedged login is
        # scrapeable. namespace="" - the counter names are bare.
        metrics_server, _ = start_metrics_server(
            settings.metrics_port, [DictCounterCollector(counters, namespace="")]
        )
        try:
            await client.login(settings.discord_token.get_secret_value())
        except discord.LoginFailure as exc:
            logger.error("Discord login failed - check RS_BOT_DISCORD_TOKEN: %s", exc)
            return 1
        session_factory = build_session_factory(engine)
        calendar = ExchangeCalendar()
        register_commands(
            tree,
            flow=SchwabAuthFlow(session_factory),
            pings=PingRoles(session_factory),
            reports=ReportCommand(session_factory, SystemClock(), counters, calendar=calendar),
            trades=TradeCommand(session_factory, SystemClock()),
            channels=ChannelSettings(session_factory, SystemClock()),
            posting=PostingSettings(session_factory),
            admin_user_id=settings.admin_user_id,
        )
        try:
            await tree.sync()
        except Exception:  # alerts do not need the commands, so a failed sync must not stop the bot
            logger.exception("could not sync slash commands - /report, /trade, /setup and /pings may be missing")
        gateway_task = asyncio.create_task(client.connect(), name="gateway")
        try:
            channel = await client.fetch_channel(settings.alert_channel_id)
        except discord.DiscordException as exc:
            logger.error(
                "cannot resolve alert channel %d - check RS_BOT_ALERT_CHANNEL_ID and the bot's "
                "invite/permissions (operator checklist §4): %s",
                settings.alert_channel_id,
                exc,
            )
            return 1
        if not isinstance(channel, discord.TextChannel):
            logger.error(
                "alert channel %d is not a text channel (%s)",
                settings.alert_channel_id,
                type(channel).__name__,
            )
            return 1
        logger.info("resolved alert channel %d (%s)", settings.alert_channel_id, channel)

        # The gateway fills the guild's role cache; an Alert's role ping is checked against it.
        ready = asyncio.create_task(client.wait_until_ready(), name="ready")
        await asyncio.wait({ready, gateway_task}, return_when=asyncio.FIRST_COMPLETED)
        if not ready.done():
            ready.cancel()
            logger.error(
                "Discord gateway ended before it was ready",
                exc_info=None if gateway_task.cancelled() else gateway_task.exception(),
            )
            return 1
        guild_id = channel.guild.id
        assert client.user is not None  # set by login
        health = HealthTracker("bot")
        worker = SweepWorker(
            session_factory,
            ChannelSender(client, client.user.id),
            alert_channel_id=settings.alert_channel_id,
            clock=SystemClock(),
            sweep_seconds=SWEEP_SECONDS,
            health=health,
            max_attempts=POST_MAX_ATTEMPTS,
            counters=counters,
            roles=DiscordGuildRoles(lambda: client.get_guild(guild_id)),
            calendar=calendar,
        )
        listener = ListenLoop(psycopg_conninfo(settings.rs_db_url), worker.wake, counters=counters)
        listen_task = asyncio.create_task(listener.run(), name="listen")
        notifier = TokenAgeNotifier(
            session_factory, AdminDirectMessenger(client, settings.admin_user_id), SystemClock()
        )
        notice_task = asyncio.create_task(notifier.run(), name="token-notices")
        # A worker of its own, so a fill that cannot be posted never delays an Alert.
        fills = FillDelivery(
            session_factory,
            DiscordFillSender(client, client.user.id),
            clock=SystemClock(),
            sweep_seconds=SWEEP_SECONDS,
            health=health,
            counters=counters,
            max_attempts=POST_MAX_ATTEMPTS,
        )
        fill_listener = ListenLoop(
            psycopg_conninfo(settings.rs_db_url), fills.wake, counters=counters, channel=FILL_NOTIFY_CHANNEL
        )
        fill_listen_task = asyncio.create_task(fill_listener.run(), name="listen-fills")
        dms = NoticeDelivery(
            session_factory,
            DiscordNoticeSender(client, client.user.id),
            clock=SystemClock(),
            sweep_seconds=SWEEP_SECONDS,
            health=health,
            counters=counters,
            max_attempts=POST_MAX_ATTEMPTS,
        )
        dm_listener = ListenLoop(
            psycopg_conninfo(settings.rs_db_url), dms.wake, counters=counters, channel=NOTICE_NOTIFY_CHANNEL
        )
        dm_listen_task = asyncio.create_task(dm_listener.run(), name="listen-notices")

        loop = asyncio.get_running_loop()
        def stop() -> None:
            worker.request_stop()
            fills.request_stop()
            dms.request_stop()

        for sig in (signal.SIGTERM, signal.SIGINT):
            loop.add_signal_handler(sig, stop)

        # run() opens with the unconditional initial sweep - the backlog
        # reconcile; a DB down at startup crashes it, and we exit 1 below.
        sweep_task = asyncio.create_task(worker.run(), name="sweep")
        fill_task = asyncio.create_task(fills.run(), name="fill-posts")
        dm_task = asyncio.create_task(dms.run(), name="paper-dms")
        done, _ = await asyncio.wait({sweep_task, gateway_task}, return_when=asyncio.FIRST_COMPLETED)

        if sweep_task in done:
            if (sweep_exc := sweep_task.exception()) is not None:
                logger.error("sweep worker crashed", exc_info=sweep_exc)
                return 1
            await fill_task
            await dm_task
            logger.info("shutdown requested - in-flight post finished")
            return 0
        # client.connect() returns only on close or a fatal gateway error;
        # transient Discord outages are reconnected inside discord.py.
        logger.error("Discord gateway ended unexpectedly", exc_info=gateway_task.exception())
        return 1
    finally:
        for task in (
            listen_task,
            sweep_task,
            gateway_task,
            notice_task,
            fill_listen_task,
            fill_task,
            dm_listen_task,
            dm_task,
        ):
            if task is None:
                continue
            task.cancel()
            with contextlib.suppress(asyncio.CancelledError, Exception):
                await task
        logger.info("counters at shutdown: %s", counters)
        if metrics_server is not None:
            metrics_server.shutdown()
        await client.close()
        await engine.dispose()


def main() -> int:
    configure_logging("bot")
    log_version()
    install_excepthooks()  # sys/threading; the asyncio half joins in run_bot
    try:
        settings = BotSettings()
    except ValidationError as exc:
        logger.error("invalid configuration: %s", exc)
        return 1
    logger.info(
        "rs_bot starting: alert_channel_id=%d sweep=%.0fs listen_channel=%s",
        settings.alert_channel_id,
        SWEEP_SECONDS,
        NOTIFY_CHANNEL,
    )
    return asyncio.run(run_bot(settings))


if __name__ == "__main__":
    sys.exit(main())
