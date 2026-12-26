"""ChannelSender against stand-ins for the discord.py objects it calls: what it sends (the
row id as the nonce, no mentions for a reply), which history message it takes for a row
(the bot's own, whose footer names the row), and how it starts a thread."""

from datetime import UTC, datetime, timedelta
from types import SimpleNamespace

import discord
import pytest
from discord.components import _component_factory

from rs_bot.discord_sender import HISTORY_MARGIN, ChannelSender
from rs_bot.layout import Layout, Row
from rs_bot.pings import GuildUnavailable
from rs_bot.render import Post, PostImage, footer_marker, report_marker
from rs_bot.testing import refusal

BOT_ID = 42
CHANNEL_ID = 10
SINCE = datetime(2026, 7, 6, 14, 30, tzinfo=UTC)


def _embed(row_id: int) -> discord.Embed:
    return discord.Embed(title="x").set_footer(text=footer_marker(row_id))


def _message(message_id: int, row_id: int | None, *, author: int = BOT_ID) -> SimpleNamespace:
    embeds = [] if row_id is None else [_embed(row_id)]
    return SimpleNamespace(id=message_id, author=SimpleNamespace(id=author), embeds=embeds, components=[])


class _Where:
    """What a channel and a thread share: sends are recorded, history is planted."""

    def __init__(self, history: list[SimpleNamespace] | None = None) -> None:
        self.sent: list[dict] = []
        self.planted = history or []
        self.history_calls: list[dict] = []
        self.history_error: Exception | None = None

    async def send(self, **kwargs):
        self.sent.append(kwargs)
        return SimpleNamespace(id=900 + len(self.sent))

    async def history(self, **kwargs):
        self.history_calls.append(kwargs)
        if self.history_error is not None:
            raise self.history_error
        for message in self.planted:
            yield message


class _Thread(_Where, discord.Thread):
    def __init__(self, thread_id: int, history: list[SimpleNamespace] | None = None) -> None:
        _Where.__init__(self, history)
        self.id = thread_id


class _PartialMessage:
    def __init__(self, channel: "_Channel", message_id: int) -> None:
        self._channel = channel
        self._message_id = message_id

    async def create_thread(self, *, name: str) -> SimpleNamespace:
        if self._channel.thread_error is not None:
            raise self._channel.thread_error
        self._channel.thread_names.append(name)
        return SimpleNamespace(id=self._message_id)


class _Channel(_Where, discord.TextChannel):
    def __init__(self, history: list[SimpleNamespace] | None = None, *, channel_id: int = CHANNEL_ID) -> None:
        _Where.__init__(self, history)
        self.id = channel_id
        self.thread_error: Exception | None = None
        self.thread_names: list[str] = []

    def get_partial_message(self, message_id: int) -> _PartialMessage:
        return _PartialMessage(self, message_id)


class _Client:
    """Channels are in the gateway's cache; threads are fetched."""

    def __init__(self, channels: list[_Channel], threads: list[_Thread]) -> None:
        self._channels = {c.id: c for c in channels}
        self._threads = {t.id: t for t in threads}

    def get_channel(self, channel_id: int):
        return self._channels.get(channel_id)

    async def fetch_channel(self, channel_id: int):
        return self._threads[channel_id]


def _sender(channel: _Channel, *threads: _Thread, others: tuple[_Channel, ...] = ()) -> ChannelSender:
    return ChannelSender(_Client([channel, *others], list(threads)), BOT_ID)  # type: ignore[arg-type]


def _http_error(code: int) -> discord.HTTPException:
    return discord.HTTPException(SimpleNamespace(status=400, reason="test"), {"code": code, "message": "test"})


async def test_an_alert_is_sent_to_the_channel_with_the_row_id_as_its_nonce():
    channel = _Channel()
    embed = _embed(7)

    message_id = await _sender(channel).send_alert(Post(embed), channel_id=CHANNEL_ID, nonce=7)

    assert message_id == 901
    (sent,) = channel.sent
    assert (sent["embed"], sent["nonce"], sent.get("content")) == (embed, 7, None)
    allowed = sent["allowed_mentions"]
    assert (allowed.everyone, allowed.users, allowed.roles) == (False, False, [])
    assert "view" not in sent  # an Alert has no button


async def test_an_alert_names_its_roles_and_allows_exactly_those_mentions():
    channel = _Channel()

    await _sender(channel).send_alert(Post(_embed(7)), channel_id=CHANNEL_ID, nonce=7, role_ids=[111, 222])

    (sent,) = channel.sent
    assert sent["content"] == "<@&111> <@&222>"
    allowed = sent["allowed_mentions"]
    assert [role.id for role in allowed.roles] == [111, 222]
    assert (allowed.everyone, allowed.users, allowed.replied_user) == (False, False, False)


async def test_what_concerns_an_alerts_message_goes_to_the_channel_named_for_it():
    first = _Channel([_message(4, 7)])
    second = _Channel(channel_id=CHANNEL_ID + 1)
    sender = _sender(first, others=(second,))

    await sender.send_alert(Post(_embed(7)), channel_id=second.id, nonce=7)
    await sender.open_thread(321, "GME alert #7", channel_id=second.id)

    assert (len(first.sent), len(second.sent)) == (0, 1)
    assert (first.thread_names, second.thread_names) == ([], ["GME alert #7"])
    assert await sender.find_alert(7, SINCE, channel_id=second.id) is None
    assert await sender.find_alert(7, SINCE, channel_id=first.id) == 4


async def test_a_channel_that_is_not_a_text_channel_is_refused():
    with pytest.raises(TypeError):
        await _sender(_Channel(), _Thread(555)).send_alert(Post(_embed(7)), channel_id=555, nonce=7)


async def test_a_reply_is_sent_to_the_thread_with_the_nonce_and_no_mentions_allowed():
    thread = _Thread(555)
    embed = _embed(8)

    await _sender(_Channel(), thread).send_reply(555, Post(embed), nonce=8)

    (sent,) = thread.sent
    assert (sent["embed"], sent["nonce"]) == (embed, 8)
    assert sent["allowed_mentions"].to_dict() == discord.AllowedMentions.none().to_dict()


async def test_history_is_read_from_a_margin_before_the_first_send():
    channel = _Channel()

    await _sender(channel).find_alert(7, SINCE, channel_id=CHANNEL_ID)

    assert channel.history_calls == [{"limit": None, "after": SINCE - HISTORY_MARGIN}]
    assert HISTORY_MARGIN > timedelta(0)


async def test_the_row_is_found_by_the_bots_own_message_naming_it():
    channel = _Channel(
        [
            _message(1, 7, author=BOT_ID + 1),  # someone quoting the id
            _message(2, None),  # the bot's, but without the marker
            _message(3, 70),  # the bot's, another row (the id is matched whole)
            _message(4, 7),
        ]
    )

    assert await _sender(channel).find_alert(7, SINCE, channel_id=CHANNEL_ID) == 4
    assert await _sender(channel).find_alert(9, SINCE, channel_id=CHANNEL_ID) is None


async def test_a_reply_is_looked_for_in_its_thread_not_the_channel():
    thread = _Thread(555, [_message(6, 8)])
    channel = _Channel([_message(5, 8)])

    assert await _sender(channel, thread).find_reply(555, 8, SINCE) == 6
    assert channel.history_calls == []


async def test_a_history_that_cannot_be_read_raises_rather_than_saying_not_found():
    channel = _Channel()
    channel.history_error = ConnectionError("down")

    with pytest.raises(ConnectionError):
        await _sender(channel).find_alert(7, SINCE, channel_id=CHANNEL_ID)


async def test_a_thread_is_started_from_the_alerts_message():
    channel = _Channel()

    thread_id = await _sender(channel).open_thread(321, "GME alert #7", channel_id=CHANNEL_ID)

    assert thread_id == 321
    assert channel.thread_names == ["GME alert #7"]


async def test_a_message_that_already_has_a_thread_gives_that_thread():
    channel = _Channel()
    channel.thread_error = _http_error(160004)

    assert await _sender(channel, _Thread(321)).open_thread(321, "GME alert #7", channel_id=CHANNEL_ID) == 321


async def test_any_other_refusal_to_start_a_thread_is_raised():
    channel = _Channel()
    channel.thread_error = _http_error(50013)  # missing permissions

    with pytest.raises(discord.HTTPException):
        await _sender(channel).open_thread(321, "GME alert #7", channel_id=CHANNEL_ID)


async def test_a_report_is_sent_to_the_thread_with_its_image_a_text_nonce_and_no_mentions():
    thread = _Thread(555)
    embed = discord.Embed(title="x")

    await _sender(_Channel(), thread).send_report(
        555, Post(embed, (PostImage("report.png", b"png", None),)), alert_id=8
    )

    (sent,) = thread.sent
    assert (sent["embed"], sent["nonce"]) == (embed, "report-8")  # never equal to a row id
    (file,) = sent["files"]
    assert file.fp.read() == b"png"
    assert sent["allowed_mentions"].to_dict() == discord.AllowedMentions.none().to_dict()


async def test_a_report_and_a_reply_with_the_same_id_are_never_taken_for_each_other():
    report = SimpleNamespace(
        id=1,
        author=SimpleNamespace(id=BOT_ID),
        embeds=[discord.Embed(title="x").set_footer(text=report_marker(8))],
        components=[],
    )
    thread = _Thread(555, [report])
    sender = _sender(_Channel(), thread)

    assert await sender.find_reply(555, 8, SINCE) is None
    assert await sender.find_report(555, 8, SINCE) == 1

    thread.planted = [_message(2, 8)]
    assert await sender.find_report(555, 8, SINCE) is None


async def test_a_layout_post_is_found_by_its_marker_in_the_message_discord_holds():
    layout = Layout("head", "panel", discord.Colour.blue(), "note", (Row("Activity", "f", "alert #9"),), ("as of",), "alert #7")
    # As discord.py reads a message back: a component it does not know, the rows, is dropped.
    read = [_component_factory(sent) for sent in Post(layout=layout).message()["view"].to_components()]
    message = SimpleNamespace(
        id=55, author=SimpleNamespace(id=BOT_ID), embeds=[], components=[c for c in read if c is not None]
    )
    channel = _Channel([message])

    assert len(message.components) == 4
    assert await _sender(channel).find_alert(7, SINCE, channel_id=CHANNEL_ID) == 55
    assert await _sender(channel).find_alert(9, SINCE, channel_id=CHANNEL_ID) is None


async def test_a_report_in_the_new_layout_is_found_in_the_message_discord_holds():
    layout = Layout(
        "**GME** Report", "panel", discord.Colour.light_grey(), "note", (Row("Popularity", "f", "text"),),
        ("Report as of now",), report_marker(8), paper_trade="GME",
    )
    read = [_component_factory(sent) for sent in Post(layout=layout).message()["view"].to_components()]
    message = SimpleNamespace(
        id=55, author=SimpleNamespace(id=BOT_ID), embeds=[], components=[c for c in read if c is not None]
    )
    sender = _sender(_Channel(), _Thread(555, [message]))

    assert await sender.find_report(555, 8, SINCE) == 55
    assert await sender.find_reply(555, 8, SINCE) is None


# -- whether Alerts can post in a channel --------------------------------------------------


class _Guild:
    def __init__(self, *, unavailable: bool = False) -> None:
        self.me = object()
        self.unavailable = unavailable


def _judged(channel: _Channel, guild: _Guild | None = None, **denied: bool) -> _Channel:
    """`channel` in a server, with every permission for the bot but the ones `denied`."""
    permissions = discord.Permissions.all()
    permissions.update(**denied)
    channel.guild = guild or _Guild()
    channel.permissions_for = lambda _member: permissions  # type: ignore[method-assign]
    return channel


async def test_a_channel_with_every_permission_has_no_problem():
    channel = _judged(_Channel())

    assert await _sender(channel).channel_problem(channel.id) is None


async def test_a_missing_permission_is_named_but_attach_files_is_not_needed():
    channel = _judged(_Channel(), send_messages=False, create_public_threads=False)
    assert await _sender(channel).channel_problem(channel.id) == (
        "I am missing: Send Messages, Create Public Threads"
    )

    channel = _judged(_Channel(), attach_files=False)
    assert await _sender(channel).channel_problem(channel.id) is None


def _fetching(outcome: Exception | object) -> ChannelSender:
    """A sender whose cache has no channel, and whose fetch ends in `outcome`."""

    async def fetch_channel(_channel_id: int):
        if isinstance(outcome, Exception):
            raise outcome
        return outcome

    client = SimpleNamespace(get_channel=lambda _channel_id: None, fetch_channel=fetch_channel)
    return ChannelSender(client, BOT_ID)  # type: ignore[arg-type]


@pytest.mark.parametrize(
    ("outcome", "problem"),
    [
        (refusal(discord.NotFound, 404), "it no longer exists"),
        (refusal(discord.Forbidden, 403), "I am missing: View Channel"),
        (_Thread(555), "it is not a text channel"),
    ],
)
async def test_a_channel_that_cannot_be_reached_has_a_problem(outcome, problem):
    assert await _fetching(outcome).channel_problem(CHANNEL_ID) == problem


async def test_an_outage_is_no_verdict_on_the_channel():
    with pytest.raises(discord.HTTPException):
        await _fetching(refusal(discord.DiscordServerError, 503)).channel_problem(CHANNEL_ID)

    channel = _judged(_Channel(), _Guild(unavailable=True), send_messages=False)
    with pytest.raises(GuildUnavailable):
        await _sender(channel).channel_problem(channel.id)

