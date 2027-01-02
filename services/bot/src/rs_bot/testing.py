"""The AlertSender seam in memory: channels, their threads, and Discord's nonce rule.

Messages are kept the way Discord keeps them, so a test can plant what a crashed process
left behind. A second send with a nonce already used is answered with the first message
(`enforce_nonce`), and history finds a message by the id in its marker, as the real
sender does, unless the test hides it.

Test-support only (the rs_persistence.testing pattern): runtime code must never import it.
"""

from collections.abc import Awaitable, Callable, Iterator, Mapping, Sequence
from dataclasses import dataclass, field
from datetime import UTC, date, datetime, timedelta
from types import SimpleNamespace
from typing import Any

import discord
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from rs_bot.discord_sender import report_nonce
from rs_bot.layout import MAX_IMAGES, Layout, check_layout
from rs_bot.pings import GuildUnavailable, RoleInfo
from rs_bot.render import (
    MAX_FIELDS,
    MAX_TOTAL,
    Post,
    Posted,
    marked_report_id,
    marked_row_id,
)
from rs_domain import (
    Alert,
    FactUnavailable,
    NextEarningsFact,
    PopularitySurgePayload,
    SurgeFacts,
    VolumeSurgeFigures,
    VolumeSurgePayload,
)
from rs_persistence import ALERT_CHANNEL, ChannelSettingRepository

HIT = datetime(2026, 7, 6, 14, 30, tzinfo=UTC)  # five minutes before the clock's default now
CHANNEL = 0  # the Alert channel the tests choose: the `where` of a message posted in it


async def choose_alert_channel(
    session_factory: async_sessionmaker[AsyncSession], channel_id: int = CHANNEL
) -> None:
    """Choose the Alert channel, as `/setup channels add` stores it."""
    async with session_factory() as session:
        await ChannelSettingRepository(session).set(ALERT_CHANNEL, channel_id, HIT)
        await session.commit()


# The channel permissions posting looks at, as discord.py names them.
CHANNEL_PERMISSIONS = (
    "view_channel",
    "send_messages",
    "embed_links",
    "attach_files",
    "read_message_history",
    "create_public_threads",
    "send_messages_in_threads",
)


def discord_channel(channel_id: int = 55, **denied: bool) -> SimpleNamespace:
    """A text channel where the bot has every permission but the ones `denied`."""
    permissions = discord.Permissions(**dict.fromkeys(CHANNEL_PERMISSIONS, True) | denied)
    return SimpleNamespace(
        id=channel_id, guild=SimpleNamespace(me=object()), permissions_for=lambda _member: permissions
    )


def discord_role(
    role_id: int,
    name: str = "role",
    *,
    assignable: bool = True,
    mentionable: bool = True,
    manage_roles: bool = True,
) -> SimpleNamespace:
    """A server role as the gateway has it, and what the bot may do with it."""
    guild = SimpleNamespace(me=SimpleNamespace(guild_permissions=SimpleNamespace(manage_roles=manage_roles)))
    return SimpleNamespace(
        id=role_id, name=name, mentionable=mentionable, is_assignable=lambda: assignable, guild=guild
    )


@dataclass
class Message:
    id: int
    where: int  # the id of the channel or the thread it was posted in
    post: Post
    nonce: int | str | None
    from_bot: bool = True
    mentions_allowed: bool = True
    role_ids: tuple[int, ...] = ()  # the roles it pinged

    @property
    def embed(self) -> discord.Embed:
        assert self.post.embed is not None, "this message is a layout: read its `text`"
        return self.post.embed

    @property
    def text(self) -> str:
        return post_text(self.post, self.role_ids)


def _strings(node: object) -> Iterator[str]:
    if isinstance(node, str):
        yield node
    elif isinstance(node, dict | list):
        for key, child in node.items() if isinstance(node, dict) else enumerate(node):
            if key != "type":
                yield from _strings(child)


def post_text(post: Post, role_ids: Sequence[int] = ()) -> str:
    """Everything a post shows a reader, rows opened, one piece to a line."""
    if post.layout is not None:
        return "\n".join(_strings(post.layout.view(role_ids).to_components()))
    embed = post.embed
    assert embed is not None
    parts = [embed.title, embed.description, *(f"{f.name}\n{f.value}" for f in embed.fields), embed.footer.text]
    return "\n".join(part for part in parts if part)


def row_texts(post: Layout) -> dict[str, str]:
    """Each row's open text without its closing line on how to read it, by label."""
    return {row.label: row.text.rsplit("\n-# ", 1)[0] for row in post.rows}


def sections(post: Layout) -> dict[str, str]:
    """Each section of a Report's rows as its heading and what stands under it."""
    found: dict[str, str] = {}
    for label, text in row_texts(post).items():
        lines = text.split("\n")
        if label == "Price and volume":
            volume = next(n for n, line in enumerate(lines) if line.startswith("Volume"))
            for part in (lines[:volume], lines[volume:]):
                head, _, unreadable = part[0].partition(": this ")
                found[head] = f"This {unreadable}" if unreadable else "\n".join(part[1:])
        elif label in ("Options", "Past hits") and lines[0].startswith(label):
            found[lines[0]] = "\n".join(lines[1:])
        else:
            found[label] = text
    return found


def check_message(message: Mapping[str, Any]) -> None:
    """What Discord would hold the arguments of any send to."""
    view, embed = message.get("view"), message.get("embed")
    images = len(message.get("files", ()))
    if isinstance(view, discord.ui.LayoutView):
        check_layout(view.to_components(), images=images)
    assert images <= MAX_IMAGES
    if embed is not None:
        assert len(embed) <= MAX_TOTAL and len(embed.fields) <= MAX_FIELDS


def check_post(post: Post, nonce: int | str, role_ids: Sequence[int] = ()) -> None:
    """`check_message` on a finished post, and the marker delivery finds it by."""
    check_message(post.message(role_ids=role_ids))
    if isinstance(nonce, int):
        assert marked_row_id(post) == nonce, "the marker does not read back"
    else:
        assert (alert_id := marked_report_id(post)) is not None and report_nonce(alert_id) == nonce


class FakeDiscord:
    def __init__(self) -> None:
        # Everything in Discord, in the order it was posted; one history, as Discord keeps it.
        self.history: list[Message] = []
        self.threads: dict[int, str] = {}  # thread id (the message id it started from) -> name
        self.thread_channels: dict[int, int] = {}  # thread id -> the channel it was opened in
        # Planted behaviour: send failures consumed one per send (None succeeds), a send that
        # posts and then fails, failures for the next thread opens and history reads.
        self.send_failures: list[Exception | None] = []
        self.fail_after_posting: list[Exception] = []
        self.open_thread_failures: list[Exception] = []
        self.history_failure: Exception | None = None
        self.fail_when: Callable[[Post], bool] | None = None
        self.hide_from_history = False
        self.before_send: Callable[[], Awaitable[None]] | None = None
        self.history_reads: list[tuple[int, datetime]] = []
        self.attach_failure: Exception | None = None  # raised for every send that carries an image
        # Channels Alerts cannot post in, with why, and a failure to tell for any channel.
        self.channel_problems: dict[int, str] = {}
        self.channel_check_failure: Exception | None = None
        self._next_id = 1000

    @property
    def messages(self) -> list[Message]:
        """The Alerts and replies in the history."""
        return [m for m in self.history if marked_report_id(m.post) is None]

    @property
    def reports(self) -> list[Message]:
        """The thread Reports in the history."""
        return [m for m in self.history if marked_report_id(m.post) is not None]

    @property
    def sent(self) -> list[discord.Embed]:
        """The embeds of the Alerts and replies; asking with a layout among them is an error."""
        return [m.embed for m in self.messages if m.from_bot]

    def plant(
        self, post: Post, nonce: int | str | None, *, where: int = CHANNEL, at: datetime | None = None
    ) -> Message:
        """A message already in Discord, as a previous run of the bot left it; `at` gives it a
        real snowflake id, so the time it was created can be read back from the id."""
        message = Message(self._mint() if at is None else discord.utils.time_snowflake(at), where, post, nonce)
        self.history.append(message)
        return message

    def in_thread(self, thread_id: int) -> list[Message]:
        return [m for m in self.messages if m.where == thread_id]

    async def channel_problem(self, channel_id: int) -> str | None:
        if self.channel_check_failure is not None:
            raise self.channel_check_failure
        return self.channel_problems.get(channel_id)

    async def send_alert(self, post: Post, *, channel_id: int, nonce: int, role_ids: Sequence[int] = ()) -> int:
        return await self._send(channel_id, post, nonce, mentions_allowed=True, role_ids=tuple(role_ids))

    async def send_reply(self, thread_id: int, post: Post, *, nonce: int) -> int:
        return await self._send(thread_id, post, nonce, mentions_allowed=False)

    async def send_report(self, thread_id: int, post: Post, *, alert_id: int) -> int:
        return await self._send(thread_id, post, report_nonce(alert_id), mentions_allowed=False)

    async def open_thread(self, message_id: int, name: str, *, channel_id: int) -> int:
        if self.open_thread_failures:
            raise self.open_thread_failures.pop(0)
        self.threads[message_id] = name
        self.thread_channels[message_id] = channel_id
        return message_id

    async def find_alert(self, row_id: int, since: datetime, *, channel_id: int) -> int | None:
        return self._find(channel_id, marked_row_id, row_id, since)

    async def find_reply(self, thread_id: int, row_id: int, since: datetime) -> int | None:
        return self._find(thread_id, marked_row_id, row_id, since)

    async def find_report(self, thread_id: int, alert_id: int, since: datetime) -> int | None:
        return self._find(thread_id, marked_report_id, alert_id, since)

    async def _send(
        self,
        where: int,
        post: Post,
        nonce: int | str,
        *,
        mentions_allowed: bool,
        role_ids: tuple[int, ...] = (),
    ) -> int:
        check_post(post, nonce, role_ids)
        if post.images and self.attach_failure is not None:
            raise self.attach_failure
        if self.before_send is not None:
            await self.before_send()
        failure = self.send_failures.pop(0) if self.send_failures else None
        if failure is not None:
            raise failure
        if self.fail_when is not None and self.fail_when(post):
            raise RuntimeError("planted send failure")
        for message in self.history:
            if message.from_bot and message.nonce == nonce and message.where == where:
                return message.id  # enforce_nonce: this author already made it
        message = Message(
            self._mint(),
            where,
            post,
            nonce,
            mentions_allowed=mentions_allowed,
            role_ids=role_ids,
        )
        self.history.append(message)
        if self.fail_after_posting:
            raise self.fail_after_posting.pop(0)
        return message.id

    def _find(
        self, where: int, marked: Callable[[Posted], int | None], row_id: int, since: datetime
    ) -> int | None:
        self.history_reads.append((where, since))
        if self.history_failure is not None:
            raise self.history_failure
        if self.hide_from_history:
            return None
        for message in self.history:
            if message.where == where and message.from_bot and marked(message.post) == row_id:
                return message.id
        return None

    def _mint(self) -> int:
        self._next_id += 1
        return self._next_id


def refusal(kind: type[discord.HTTPException], status: int) -> discord.HTTPException:
    """Discord's error answer with this status, as discord.py raises it."""
    return kind(SimpleNamespace(status=status, reason="test"), "test")


class FakeRoles:
    """The server's roles, as `GuildRoles` reads them: add one, delete one, make one unmanageable."""

    def __init__(self) -> None:
        self._roles: dict[int, RoleInfo] = {}
        self.guild_known = True

    def add(
        self, role_id: int, name: str = "role", *, assignable: bool = True, mentionable: bool = True
    ) -> RoleInfo:
        self._roles[role_id] = RoleInfo(role_id, name, assignable, mentionable)
        return self._roles[role_id]

    def delete(self, role_id: int) -> None:
        del self._roles[role_id]

    def role(self, role_id: int) -> RoleInfo | None:
        if not self.guild_known:
            raise GuildUnavailable
        return self._roles.get(role_id)


@dataclass
class FakeMember:
    """One member's roles, changed by the bot as Discord would: a role the bot may not touch is
    refused with a 403, and `fail_with` plants any other refusal."""

    id: int = 7
    role_ids: set[int] = field(default_factory=set)
    forbidden: set[int] = field(default_factory=set)
    fail_with: discord.HTTPException | None = None

    @property
    def roles(self) -> list[discord.Role]:
        return [SimpleNamespace(id=role_id) for role_id in self.role_ids]  # type: ignore[misc]

    async def add_roles(self, *roles: discord.abc.Snowflake, reason: str | None = None) -> None:
        for role in roles:
            self._check(role.id)
            self.role_ids.add(role.id)

    async def remove_roles(self, *roles: discord.abc.Snowflake, reason: str | None = None) -> None:
        for role in roles:
            self._check(role.id)
            self.role_ids.discard(role.id)

    def _check(self, role_id: int) -> None:
        if self.fail_with is not None:
            raise self.fail_with
        if role_id in self.forbidden:
            response = SimpleNamespace(status=403, reason="Missing Permissions")
            raise discord.Forbidden(response, "Missing Permissions")


class FakeMessenger:
    """The operator's DMs; `fail` makes every send raise."""

    def __init__(self) -> None:
        self.sent: list[str] = []
        self.fail = False

    async def send_dm(self, text: str) -> None:
        if self.fail:
            raise RuntimeError("DMs closed")
        self.sent.append(text)


class FixedClock:
    def __init__(self, now: datetime = datetime(2026, 7, 6, 14, 35, tzinfo=UTC)) -> None:
        self._now = now

    def now(self) -> datetime:
        return self._now

    def advance(self, by: timedelta) -> None:
        self._now += by


def alert(symbol: str) -> Alert:
    return Alert(
        symbol=symbol,
        trigger="volume_threshold",
        triggered_at=HIT,
        payload={"volume": 750_000, "threshold": 500_000},
    )


def surge_alert(facts: SurgeFacts | None = None) -> Alert:
    """A popularity-surge Alert on GME; with no `facts`, every supporting fact is unavailable."""
    unavailable = FactUnavailable(reason="test")
    payload = PopularitySurgePayload(
        rule_version="1",
        polled_at=HIT,
        fired=("rank_jump",),
        rank=5,
        mentions=100,
        rank_24h_ago=80,
        mentions_24h_ago=None,
        rank_gain=75,
        mention_ratio=None,
        mention_multiplier=5.0,
        mention_min_prior=15,
        facts=facts
        or SurgeFacts(price_move=unavailable, next_earnings=unavailable),
    )
    return Alert(
        symbol="GME",
        trigger="popularity_surge",
        triggered_at=HIT,
        payload=payload.model_dump(mode="json"),
        rule_version="1",
    )


def volume_figures(*, price_move: bool = False, **overrides: object) -> VolumeSurgeFigures:
    """What a Volume surge hit on ABCD was judged on: volume only, or with a price move."""
    values: dict = {
        "polled_at": HIT,
        "fired": ("unusual_volume", "price_move") if price_move else ("unusual_volume",),
        "price": 21.56 if price_move else 20.14,
        "volume": 2_100_000,
        "normal_by_time": 340_000.0,
        "volume_multiple": 6.18,
        "change": 0.071 if price_move else 0.004,
        "benchmark_change": 0.002,
        "typical_move": 0.03,
        "move_multiple": 2.3 if price_move else 0.1,
    }
    return VolumeSurgeFigures(**(values | overrides))


def volume_alert(figures: VolumeSurgeFigures | None = None) -> Alert:
    figures = figures or volume_figures()
    payload = VolumeSurgePayload(
        rule_version="1",
        figures=figures,
        next_earnings=NextEarningsFact(date=date(2027, 2, 4), estimated=True),
    )
    return Alert(
        symbol="ABCD",
        trigger="volume_surge",
        triggered_at=figures.polled_at,
        payload=payload.model_dump(mode="json"),
        rule_version="1",
        alert_price=figures.price,
        quote_time=figures.polled_at,
    )
