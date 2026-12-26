"""`/setup show`, from the interaction to the private answer, over the real database with
Discord faked."""

from datetime import timedelta
from types import SimpleNamespace

import pytest
from discord import app_commands
from pydantic import SecretStr

from rs_bot.commands import add_show_command
from rs_bot.setup_show import WARNING, SetupOverview
from rs_bot.testing import (
    CHANNEL_PERMISSIONS,
    FixedClock,
    discord_channel,
    discord_role,
)
from rs_domain import POPULARITY_SURGE, VOLUME_SURGE, PostingChoice
from rs_persistence import (
    ALERT_CHANNEL,
    PAPER_TRADING_CHANNEL,
    ChannelSettingRepository,
    SchwabTokenStore,
    TriggerPostingRepository,
    TriggerRoleRepository,
)

NOW = FixedClock().now()
ADMIN = 900
ALERTS, PAPER = 55, 66
SURGE_ROLE, VOLUME_ROLE = 501, 502
ISSUED = NOW - timedelta(days=1)
EXPIRES = int((ISSUED + timedelta(days=7)).timestamp())
CHOOSE_ALERTS = "`/setup channels add`, purpose Alerts"
CHOOSE_PAPER = "`/setup channels add`, purpose Paper trading"
WEBHOOK = "https://discord.test/api/webhooks/1/webhook-token"


class Server:
    """The channels and roles the gateway knows."""

    def __init__(self) -> None:
        self.channels = {ALERTS: discord_channel(), PAPER: discord_channel()}
        self.roles = {role_id: discord_role(role_id) for role_id in (SURGE_ROLE, VOLUME_ROLE)}


@pytest.fixture
def server() -> Server:
    return Server()


async def _show(
    session_factory,
    server: Server,
    *,
    ops_webhook: str | None = WEBHOOK,
    admin_user_id: int | None = ADMIN,
) -> str:
    setup = app_commands.Group(name="setup", description="Bot setup")
    add_show_command(
        setup,
        SetupOverview(
            session_factory,
            FixedClock(),
            ops_webhook=None if ops_webhook is None else SecretStr(ops_webhook),
            admin_user_id=admin_user_id,
        ),
    )
    sent: list[str] = []

    async def send_message(content: str, *, ephemeral: bool) -> None:
        assert ephemeral
        sent.append(content)

    interaction = SimpleNamespace(
        guild=SimpleNamespace(get_channel=server.channels.get, get_role=server.roles.get),
        response=SimpleNamespace(send_message=send_message),
    )
    await setup.get_command("show").callback(interaction)
    (content,) = sent
    assert len(content) <= 2000
    return content


async def _issue_token(session_factory, issued) -> None:
    await SchwabTokenStore(session_factory).save(
        {"creation_timestamp": int(issued.timestamp()), "token": {"refresh_token": "SECRET"}}
    )


async def _set_up(session_factory) -> None:
    async with session_factory() as session:
        channels = ChannelSettingRepository(session)
        await channels.set(ALERT_CHANNEL, ALERTS, NOW)
        await channels.set(PAPER_TRADING_CHANNEL, PAPER, NOW)
        posting = TriggerPostingRepository(session)
        await posting.set(VOLUME_SURGE, PostingChoice.PRICE_MOVES)
        roles = TriggerRoleRepository(session)
        await roles.set(POPULARITY_SURGE, SURGE_ROLE)
        await roles.set(VOLUME_SURGE, VOLUME_ROLE)
        await session.commit()
    await _issue_token(session_factory, ISSUED)


def _faults(answer: str) -> list[str]:
    return [line.removeprefix(f"{WARNING} ") for line in answer.splitlines() if line.startswith(WARNING)]


async def test_everything_set_is_listed_and_nothing_is_marked(session_factory, server):
    await _set_up(session_factory)

    answer = await _show(session_factory, server)

    assert answer == (
        "**Channels**\n"
        f"Alerts: <#{ALERTS}>\n"
        f"Paper trading: <#{PAPER}>\n"
        "\n"
        "**Popularity surge**\n"
        "Posting: On\n"
        f"Role: <@&{SURGE_ROLE}>\n"
        "\n"
        "**Volume surge**\n"
        "Posting: Price moves only\n"
        f"Role: <@&{VOLUME_ROLE}>\n"
        "\n"
        "**Schwab sign-in**\n"
        f"Expires <t:{EXPIRES}:f> (<t:{EXPIRES}:R>)\n"
        "\n"
        "**Operator**\n"
        "Ops webhook: set\n"
        f"Admin user: <@{ADMIN}>"
    )
    assert "webhook-token" not in answer


# Compose passes an unset variable through as "".
@pytest.mark.parametrize("unset", [None, ""])
async def test_with_nothing_set_each_missing_thing_is_marked_and_the_choices_are_not(
    session_factory, server, unset
):
    answer = await _show(session_factory, server, ops_webhook=unset, admin_user_id=None)

    assert _faults(answer) == [
        f"Alerts: no channel. Fix: {CHOOSE_ALERTS}",
        f"Paper trading: no channel. Fix: {CHOOSE_PAPER}",
        "Never signed in. Fix: `/setup schwab`",
        "Ops webhook: not set. Fix: set `RS_OPS_WEBHOOK_URL` in .env",
        "Admin user: not set, so only the server owner can run /setup schwab. "
        "Fix: set `RS_BOT_ADMIN_USER_ID` in .env",
    ]
    assert "**Popularity surge**\nPosting: On\nRole: none" in answer
    assert "**Volume surge**\nPosting: Off\nRole: none" in answer


@pytest.mark.parametrize(
    ("denied", "missing"),
    [
        ({"view_channel": False}, "View Channel"),
        ({"embed_links": False, "attach_files": False}, "Embed Links, Attach Files"),
        ({"embed_links": False, "create_public_threads": False}, "Embed Links, Create Public Threads"),
    ],
)
async def test_a_channel_missing_a_permission_is_marked(session_factory, server, denied, missing):
    await _set_up(session_factory)
    server.channels[ALERTS] = discord_channel(**denied)

    assert _faults(await _show(session_factory, server)) == [
        f"Alerts: <#{ALERTS}>, where I am missing: {missing}. "
        f"Fix: allow that in the channel's permissions, or choose another with {CHOOSE_ALERTS}"
    ]


async def test_an_alert_channel_without_attach_files_is_marked(session_factory, server):
    await _set_up(session_factory)
    server.channels = {ALERTS: discord_channel(attach_files=False), PAPER: discord_channel(attach_files=False)}

    # Paper trading posts no files, so it needs none.
    assert _faults(await _show(session_factory, server)) == [
        f"Alerts: <#{ALERTS}>, where I am missing: Attach Files, so charts are left out. "
        "Fix: allow that in the channel's permissions"
    ]


async def test_a_deleted_channel_is_marked(session_factory, server):
    await _set_up(session_factory)
    del server.channels[PAPER]

    assert _faults(await _show(session_factory, server)) == [
        f"Paper trading: a channel that no longer exists (id {PAPER}). Fix: {CHOOSE_PAPER}"
    ]


@pytest.mark.parametrize(
    ("role", "fault"),
    [
        (None, f"Role: one that no longer exists (id {VOLUME_ROLE}). Fix: `/setup roles add`"),
        (
            discord_role(VOLUME_ROLE, assignable=False),
            f"Role: <@&{VOLUME_ROLE}>, which I cannot manage, so /pings cannot change it. "
            "Fix: give me Manage Roles and move my role above it",
        ),
        (
            discord_role(VOLUME_ROLE, mentionable=False),
            f"Role: <@&{VOLUME_ROLE}>, which is not mentionable, so an Alert does not notify it. "
            "Fix: turn on 'Allow anyone to @mention this role'",
        ),
    ],
)
async def test_a_broken_role_is_marked(session_factory, server, role, fault):
    await _set_up(session_factory)
    if role is None:
        del server.roles[VOLUME_ROLE]
    else:
        server.roles[VOLUME_ROLE] = role

    assert _faults(await _show(session_factory, server)) == [fault]


async def test_an_expired_sign_in_is_marked(session_factory, server):
    await _set_up(session_factory)
    issued = NOW - timedelta(days=7)
    await _issue_token(session_factory, issued)

    answer = await _show(session_factory, server)

    assert _faults(answer) == [f"Expired <t:{int(NOW.timestamp())}:R>. Fix: `/setup schwab`"]
    assert "SECRET" not in answer


async def test_the_longest_answer_fits_in_one_message(session_factory, server):
    await _set_up(session_factory)
    server.channels = {
        channel_id: discord_channel(**dict.fromkeys(CHANNEL_PERMISSIONS[1:], False)) for channel_id in (ALERTS, PAPER)
    }
    server.roles = {r: discord_role(r, assignable=False) for r in (SURGE_ROLE, VOLUME_ROLE)}
    await _issue_token(session_factory, NOW - timedelta(days=30))

    # _show checks the length.
    assert len(_faults(await _show(session_factory, server, ops_webhook=None, admin_user_id=None))) == 7
