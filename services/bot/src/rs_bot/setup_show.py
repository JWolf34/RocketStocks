"""`/setup show`: every setting, and what is missing or broken.

One private answer, short lines for a phone. A line that needs fixing starts with a warning mark
and ends with the command or variable that fixes it. A Trigger that is off or pings no role is a
choice, so it is shown unmarked. No secret is shown: the Ops webhook is only set or not set.

The logic here is discord-free over `ChannelInfo` and `GuildRoles`.
"""

from collections.abc import Callable

from pydantic import SecretStr
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from rs_bot.channels import PURPOSE_LABELS, ChannelInfo
from rs_bot.pings import GuildRoles
from rs_bot.posting import CHOICE_LABELS
from rs_bot.render import when
from rs_bot.token_notices import TOKEN_LIFETIME
from rs_bot.triggers import TRIGGER_LABELS
from rs_domain import Clock
from rs_persistence import (
    ChannelSettingRepository,
    TriggerPostingRepository,
    TriggerRoleRepository,
)
from rs_query import schwab_token_issued_at

WARNING = "⚠️"

# What the bot may do in the channel with this id, as far as posting a purpose there needs;
# None when the channel does not exist (any more).
FindChannel = Callable[[int, str], ChannelInfo | None]


def _fault(problem: str, fix: str) -> str:
    return f"{WARNING} {problem}. Fix: {fix}"


def _channel_line(purpose: str, channel_id: int | None, find: FindChannel) -> str:
    label = PURPOSE_LABELS[purpose]
    choose = f"`/setup channels add`, purpose {label}"
    if channel_id is None:
        return _fault(f"{label}: no channel", choose)
    channel = find(channel_id, purpose)
    if channel is None:
        return _fault(f"{label}: a channel that no longer exists (id {channel_id})", choose)
    if channel.missing:
        missing = [*channel.missing, *(["Attach Files"] if channel.charts_left_out else [])]
        return _fault(
            f"{label}: <#{channel_id}>, where I am missing: {', '.join(missing)}",
            f"allow that in the channel's permissions, or choose another with {choose}",
        )
    if channel.charts_left_out:
        return _fault(
            f"{label}: <#{channel_id}>, where I am missing: Attach Files, so charts are left out",
            "allow that in the channel's permissions",
        )
    return f"{label}: <#{channel_id}>"


def _role_line(role_id: int | None, roles: GuildRoles) -> str:
    if role_id is None:
        return "Role: none"
    role = roles.role(role_id)
    if role is None:
        return _fault(f"Role: one that no longer exists (id {role_id})", "`/setup roles add`")
    if not role.assignable:
        return _fault(
            f"Role: <@&{role_id}>, which I cannot manage, so /pings cannot change it",
            "give me Manage Roles and move my role above it",
        )
    if not role.mentionable:
        return _fault(
            f"Role: <@&{role_id}>, which is not mentionable, so an Alert does not notify it",
            "turn on 'Allow anyone to @mention this role'",
        )
    return f"Role: <@&{role_id}>"


class SetupOverview:
    def __init__(
        self,
        session_factory: async_sessionmaker[AsyncSession],
        clock: Clock,
        *,
        ops_webhook: SecretStr | None,
        admin_user_id: int | None,
    ) -> None:
        self._session_factory = session_factory
        self._clock = clock
        # Compose passes an unset variable through as "". Only whether it is set is kept.
        self._ops_webhook_set = bool(ops_webhook)
        self._admin_user_id = admin_user_id

    async def show(self, find_channel: FindChannel, roles: GuildRoles) -> str:
        async with self._session_factory() as session:
            channel_repo = ChannelSettingRepository(session)
            channels = {purpose: await channel_repo.get(purpose) for purpose in PURPOSE_LABELS}
            posting = await TriggerPostingRepository(session).choices()
            role_ids = await TriggerRoleRepository(session).all()
            issued_at = await schwab_token_issued_at(session)

        lines = ["**Channels**"]
        for purpose, setting in channels.items():
            lines.append(_channel_line(purpose, None if setting is None else setting.channel_id, find_channel))
        for trigger, label in TRIGGER_LABELS.items():
            lines += [
                "",
                f"**{label}**",
                f"Posting: {CHOICE_LABELS[posting[trigger]]}",
                _role_line(role_ids.get(trigger), roles),
            ]
        lines += ["", "**Schwab sign-in**"]
        if issued_at is None:
            lines.append(_fault("Never signed in", "`/setup schwab`"))
        else:
            expires_at = issued_at + TOKEN_LIFETIME
            if expires_at <= self._clock.now():
                lines.append(_fault(f"Expired <t:{int(expires_at.timestamp())}:R>", "`/setup schwab`"))
            else:
                lines.append(f"Expires {when(expires_at)}")
        lines += ["", "**Operator**"]
        if self._ops_webhook_set:
            lines.append("Ops webhook: set")
        else:
            lines.append(_fault("Ops webhook: not set", "set `RS_OPS_WEBHOOK_URL` in .env"))
        if self._admin_user_id is None:
            lines.append(
                _fault(
                    "Admin user: not set, so only the server owner can run /setup schwab",
                    "set `RS_BOT_ADMIN_USER_ID` in .env",
                )
            )
        else:
            lines.append(f"Admin user: <@{self._admin_user_id}>")
        return "\n".join(lines)
