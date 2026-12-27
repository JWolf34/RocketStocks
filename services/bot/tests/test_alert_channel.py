"""The Alert channel: none chosen, one that is deleted or the bot cannot post in, an outage,
and a change of channel. Delivery is the sweep over the real database, with Discord faked."""

from datetime import timedelta
from types import SimpleNamespace

import discord
import pytest
from sqlalchemy import select

from rs_bot.counters import new_counters
from rs_bot.pings import GuildUnavailable, channel_guild_roles
from rs_bot.render import render
from rs_bot.sweep import SweepWorker
from rs_bot.testing import (
    CHANNEL,
    HIT,
    FakeDiscord,
    FakeRoles,
    FixedClock,
    choose_alert_channel,
    refusal,
)
from rs_bot.testing import alert as _alert
from rs_bot.testing import surge_alert as _surge_alert
from rs_domain import POPULARITY_SURGE, Alert, Delivery
from rs_observability import HealthTracker
from rs_persistence import (
    ALERT_CHANNEL,
    AlertRepository,
    AlertRow,
    ChannelSettingRepository,
    PendingAlert,
    ReportDeliveryRow,
    TriggerRoleRepository,
)
from rs_sources.calendar import ExchangeCalendar

LATER = 500  # a channel chosen after the first
SOON = HIT + timedelta(minutes=5)


def _worker(session_factory, fake: FakeDiscord, *, clock: FixedClock | None = None, **overrides) -> SweepWorker:
    options = {
        "sweep_seconds": 60,
        "health": HealthTracker("bot"),
        "counters": new_counters(),
        "retry_gap_seconds": 0,
    } | overrides
    return SweepWorker(
        session_factory, fake, clock=clock or FixedClock(SOON), calendar=ExchangeCalendar(), **options
    )


async def _insert(session_factory, *alerts: Alert) -> list[int]:
    async with session_factory() as s:
        ids = [await AlertRepository(s).insert(a) for a in alerts]
        await s.commit()
    return ids


async def _row(session_factory, row_id: int) -> AlertRow:
    async with session_factory() as s:
        return await s.get_one(AlertRow, row_id)


async def _remove_channel(session_factory) -> None:
    async with session_factory() as s:
        assert await ChannelSettingRepository(s).remove(ALERT_CHANNEL)
        await s.commit()


async def _mark_sending(session_factory, row_id: int, channel_id: int | None = None) -> None:
    async with session_factory() as s:
        assert await AlertRepository(s).mark_sending(row_id, channel_id)
        await s.commit()


def _about_channel(notices: list[str]) -> list[str]:
    return [n for n in notices if "Alert channel" in n]


async def test_alerts_wait_for_a_channel_without_using_attempts_and_post_once_one_is_chosen(
    session_factory, notices
):
    (row_id,) = await _insert(session_factory, _alert("AAA"))
    fake = FakeDiscord()
    worker = _worker(session_factory, fake, max_attempts=2)

    for _ in range(4):
        await worker.sweep()

    row = await _row(session_factory, row_id)
    assert (row.delivery, row.post_attempts, fake.messages) == (Delivery.PENDING, 0, [])
    (ping,) = notices
    assert "No usable Alert channel" in ping
    assert "/setup channels add" in ping

    await choose_alert_channel(session_factory)
    await worker.sweep()
    await worker.sweep()

    assert [m.where for m in fake.messages] == [CHANNEL]
    assert notices[1:] == [f"The Alert channel is usable: Alerts post to channel {CHANNEL}."]


async def test_ops_hears_of_no_channel_with_nothing_waiting(session_factory, notices):
    worker = _worker(session_factory, FakeDiscord())

    await worker.sweep()
    await worker.sweep()

    assert len(_about_channel(notices)) == 1


async def test_an_alert_that_waited_over_an_hour_is_recorded_stale(session_factory):
    (row_id,) = await _insert(session_factory, _alert("AAA"))
    fake = FakeDiscord()
    clock = FixedClock(SOON)
    worker = _worker(session_factory, fake, clock=clock)
    await worker.sweep()

    clock.advance(timedelta(hours=1))
    await worker.sweep()

    assert (await _row(session_factory, row_id)).delivery == Delivery.STALE
    assert fake.messages == []


async def test_a_channel_the_bot_cannot_post_in_counts_as_none(session_factory, notices):
    await choose_alert_channel(session_factory)
    (row_id,) = await _insert(session_factory, _alert("AAA"))
    fake = FakeDiscord()
    fake.channel_problems[CHANNEL] = "I am missing: Send Messages"
    worker = _worker(session_factory, fake, max_attempts=2)

    for _ in range(3):
        await worker.sweep()

    assert (await _row(session_factory, row_id)).post_attempts == 0
    (ping,) = notices
    assert "Send Messages" in ping and "/setup channels add" in ping

    del fake.channel_problems[CHANNEL]
    await worker.sweep()

    assert [m.where for m in fake.messages] == [CHANNEL]
    assert len(_about_channel(notices)) == 2


async def test_a_send_refused_by_the_channel_uses_no_attempt_and_goes_to_the_next_one(session_factory, notices):
    await choose_alert_channel(session_factory)
    (row_id,) = await _insert(session_factory, _alert("AAA"))
    fake = FakeDiscord()
    fake.send_failures = [refusal(discord.Forbidden, 403)]

    async def lose_the_permission() -> None:  # between the check and the send
        fake.channel_problems[CHANNEL] = "I am missing: Send Messages"

    fake.before_send = lose_the_permission
    worker = _worker(session_factory, fake, max_attempts=2)

    await worker.sweep()

    row = await _row(session_factory, row_id)
    assert (row.delivery, row.post_attempts, row.sending_at, row.channel_id) == (Delivery.PENDING, 0, None, None)
    (ping,) = notices  # and Discord is not reported failing
    assert "No usable Alert channel" in ping

    fake.before_send = None
    await choose_alert_channel(session_factory, LATER)
    await worker.sweep()

    assert [m.where for m in fake.messages] == [LATER]


async def test_a_send_to_a_channel_just_deleted_uses_no_attempt(session_factory, notices):
    await choose_alert_channel(session_factory)
    (row_id,) = await _insert(session_factory, _alert("AAA"))
    fake = FakeDiscord()
    fake.send_failures = [refusal(discord.NotFound, 404)]

    await _worker(session_factory, fake).sweep()

    row = await _row(session_factory, row_id)
    assert (row.delivery, row.post_attempts) == (Delivery.PENDING, 0)
    (ping,) = notices
    assert "no longer exists" in ping


async def test_a_refusal_that_leaves_the_channel_usable_is_a_failed_attempt(session_factory, notices):
    # As when Discord refuses a message's image for want of Attach Files.
    await choose_alert_channel(session_factory)
    (row_id,) = await _insert(session_factory, _alert("AAA"))
    fake = FakeDiscord()
    fake.send_failures = [refusal(discord.Forbidden, 403)]
    worker = _worker(session_factory, fake)

    await worker.sweep()

    assert (await _row(session_factory, row_id)).post_attempts == 1
    assert _about_channel(notices) == []


async def test_an_outage_is_not_a_missing_channel(session_factory, notices):
    await choose_alert_channel(session_factory)
    (row_id,) = await _insert(session_factory, _alert("AAA"))
    fake = FakeDiscord()
    fake.channel_check_failure = refusal(discord.DiscordServerError, 503)
    fake.send_failures = [refusal(discord.DiscordServerError, 503)]
    worker = _worker(session_factory, fake)

    await worker.sweep()

    assert (await _row(session_factory, row_id)).post_attempts == 1
    assert _about_channel(notices) == []
    assert notices[0].startswith("Discord is failing")

    await worker.sweep()
    assert [m.where for m in fake.messages] == [CHANNEL]


async def test_a_reply_and_a_report_reach_the_thread_after_the_channel_is_removed(session_factory):
    await choose_alert_channel(session_factory)
    (alert_id,) = await _insert(session_factory, _surge_alert())
    fake = FakeDiscord()
    # The Report waits: its first send fails.
    fake.send_failures = [None, RuntimeError("planted")]
    worker = _worker(session_factory, fake)
    await worker.sweep()
    (thread_id,) = fake.threads
    assert fake.reports == []
    await _remove_channel(session_factory)
    reply = _surge_alert().model_copy(update={"reply_to": alert_id, "triggered_at": HIT + timedelta(minutes=2)})
    (reply_id,) = await _insert(session_factory, reply)

    await worker.sweep()

    assert [m.nonce for m in fake.in_thread(thread_id)] == [reply_id]
    assert [m.where for m in fake.reports] == [thread_id]
    async with session_factory() as s:
        report = await s.scalar(select(ReportDeliveryRow).where(ReportDeliveryRow.alert_id == alert_id))
    assert report.delivery == Delivery.POSTED


async def test_a_crash_is_reconciled_in_the_alerts_own_channel_with_none_chosen_now(session_factory):
    alert = _alert("AAA")
    (row_id,) = await _insert(session_factory, alert)
    await _mark_sending(session_factory, row_id, CHANNEL)
    fake = FakeDiscord()
    posted = fake.plant(render(PendingAlert(id=row_id, alert=alert)), nonce=row_id)

    await _worker(session_factory, fake).sweep()

    assert fake.messages == [posted]
    row = await _row(session_factory, row_id)
    assert (row.delivery, row.message_id) == (Delivery.POSTED, posted.id)
    assert fake.thread_channels == {posted.id: CHANNEL}


async def test_a_history_the_bot_may_not_read_is_not_discord_failing(session_factory, notices):
    await choose_alert_channel(session_factory, LATER)
    (row_id,) = await _insert(session_factory, _alert("AAA"))
    await _mark_sending(session_factory, row_id, CHANNEL)
    fake = FakeDiscord()
    fake.history_failure = refusal(discord.Forbidden, 403)

    await _worker(session_factory, fake).sweep()

    assert (await _row(session_factory, row_id)).delivery == Delivery.SENDING
    assert fake.messages == []  # it may have posted, so it is not sent to the chosen channel
    (ping,) = notices
    assert f"Alert #{row_id}" in ping and "may or may not have posted" in ping


async def test_a_crash_with_no_channel_stored_or_chosen_waits_to_be_checked(session_factory):
    (row_id,) = await _insert(session_factory, _alert("AAA"))
    await _mark_sending(session_factory, row_id)
    fake = FakeDiscord()

    await _worker(session_factory, fake).sweep()

    assert (await _row(session_factory, row_id)).delivery == Delivery.SENDING
    assert (fake.history_reads, fake.messages) == ([], [])


async def test_the_server_for_role_pings_is_that_of_a_channel_chosen_after_start_up(session_factory):
    async with session_factory() as s:
        await TriggerRoleRepository(s).set(POPULARITY_SURGE, 501)
        await s.commit()
    await _insert(session_factory, _surge_alert())
    roles = FakeRoles()
    roles.add(501)
    asked: list[int] = []

    def roles_in(channel_id: int) -> FakeRoles:
        asked.append(channel_id)
        return roles

    fake = FakeDiscord()
    worker = _worker(session_factory, fake, roles_in=roles_in)
    await worker.sweep()  # no channel yet

    await choose_alert_channel(session_factory, LATER)
    await worker.sweep()

    assert asked == [LATER]
    assert [(m.where, m.role_ids) for m in fake.messages] == [(LATER, (501,))]


def test_the_roles_are_those_of_the_channels_server():
    me = SimpleNamespace(guild_permissions=SimpleNamespace(manage_roles=True))
    role = SimpleNamespace(
        id=501, name="surge", mentionable=True, is_assignable=lambda: True, guild=SimpleNamespace(me=me)
    )
    guild = SimpleNamespace(get_role=lambda role_id: role if role_id == 501 else None)
    channels = {LATER: SimpleNamespace(guild=guild)}
    client = SimpleNamespace(get_channel=channels.get)

    assert channel_guild_roles(client, LATER).role(501).name == "surge"
    assert channel_guild_roles(client, LATER).role(9) is None
    with pytest.raises(GuildUnavailable):
        channel_guild_roles(client, CHANNEL).role(501)
