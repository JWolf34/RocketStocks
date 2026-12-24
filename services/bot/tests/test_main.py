"""Daemon seams that don't need Discord: the DSN conversion for the raw-psycopg LISTEN
connection. The full lifecycle (channel resolution, SIGTERM, kill/restart) is covered by
the live acceptance runbook; the Discord sender is in test_discord_sender. The start-up
wiring runs with Discord, the database listener and the daemons faked."""

import asyncio

import discord

import rs_bot.__main__ as bot_main
from rs_bot.__main__ import psycopg_conninfo
from rs_bot.settings import BotSettings
from rs_sources.calendar import ExchangeCalendar


def test_psycopg_conninfo_strips_the_sqlalchemy_driver():
    assert (
        psycopg_conninfo("postgresql+psycopg://u:p@localhost:5498/rs")
        == "postgresql://u:p@localhost:5498/rs"
    )


class _Channel:
    guild = discord.Object(id=1)


class _Client:
    """Enough of discord.Client for start-up: logs in, resolves a text channel and stays up."""

    user = discord.Object(id=2)

    def __init__(self, **kwargs) -> None:
        pass

    async def login(self, token: str) -> None:
        pass

    async def connect(self) -> None:
        await asyncio.Event().wait()

    async def fetch_channel(self, channel_id: int) -> _Channel:
        return _Channel()

    async def wait_until_ready(self) -> None:
        pass

    async def close(self) -> None:
        pass


class _Daemon:
    """A worker that returns at once: the sweep, a listener, the token notices and paper
    trading's two deliveries."""

    def __init__(self, *args, **kwargs) -> None:
        self.wake = self.request_stop = lambda: None

    async def run(self) -> None:
        pass


async def test_start_up_gives_the_report_command_and_the_thread_reports_the_trading_calendar(monkeypatch):
    calendars = {}

    def command(*args, calendar, **kwargs):
        calendars["/report"] = calendar

    class Sweep(_Daemon):
        def __init__(self, *args, calendar, **kwargs) -> None:
            super().__init__()
            calendars["thread Report"] = calendar

    async def sync() -> None:
        pass

    tree = type("Tree", (), {"sync": staticmethod(sync)})
    monkeypatch.setattr(discord, "Client", _Client)
    monkeypatch.setattr(discord, "TextChannel", _Channel)
    monkeypatch.setattr(discord.app_commands, "CommandTree", lambda client: tree())
    monkeypatch.setattr(bot_main, "register_commands", lambda *args, **kwargs: None)
    monkeypatch.setattr(bot_main, "start_metrics_server", lambda *args: (None, None))
    monkeypatch.setattr(bot_main, "install_excepthooks", lambda: None)
    monkeypatch.setattr(bot_main, "ReportCommand", command)
    monkeypatch.setattr(bot_main, "SweepWorker", Sweep)
    monkeypatch.setattr(bot_main, "ListenLoop", _Daemon)
    monkeypatch.setattr(bot_main, "TokenAgeNotifier", _Daemon)
    monkeypatch.setattr(bot_main, "FillDelivery", _Daemon)
    monkeypatch.setattr(bot_main, "NoticeDelivery", _Daemon)
    monkeypatch.setattr(asyncio.get_running_loop(), "add_signal_handler", lambda *args: None)
    monkeypatch.setenv("RS_DB_URL", "postgresql+psycopg://u:p@localhost:1/none")
    monkeypatch.setenv("RS_BOT_DISCORD_TOKEN", "token")
    monkeypatch.setenv("RS_BOT_ALERT_CHANNEL_ID", "3")
    settings = BotSettings(_env_file=None)

    assert await bot_main.run_bot(settings) == 0

    assert set(calendars) == {"/report", "thread Report"}
    assert all(isinstance(calendar, ExchangeCalendar) for calendar in calendars.values())
