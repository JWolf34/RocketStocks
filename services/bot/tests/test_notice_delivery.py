"""The direct messages about waiting trades, from the stored notice to what Discord was sent.

The database is real and the clock fixed; Discord is faked at the sender seam.
"""

from datetime import UTC, datetime
from decimal import Decimal
from types import SimpleNamespace

import discord
import pytest
from sqlalchemy import select

from rs_bot.counters import new_counters
from rs_bot.notice_delivery import DiscordNoticeSender, NoticeDelivery
from rs_bot.testing import FixedClock
from rs_domain import Delivery, NoticeFacts, NoticeKind, TradeSide
from rs_observability import HealthTracker
from rs_persistence import PaperNoticeRepository, PaperNoticeRow

NOW = datetime(2026, 7, 7, 13, 31, tzinfo=UTC)
PLAYER = 7
TEXT = "Your waiting buy of 10 NVDA was cancelled: there was no price for NVDA before the market closed."


class FakeDMs:
    def __init__(self) -> None:
        self.sent: list[tuple[int, str]] = []
        self.failure: Exception | None = None
        self.found: int | None = None

    async def send_dm(self, player_id: int, text: str, *, notice_id: int) -> int:
        if self.failure is not None:
            raise self.failure
        self.sent.append((player_id, text))
        return 100 + notice_id

    async def find_dm(self, player_id, text, since, recorded) -> int | None:
        if self.failure is not None:
            raise self.failure
        return self.found


def delivery(session_factory, sender: FakeDMs, counters=None) -> NoticeDelivery:
    return NoticeDelivery(
        session_factory,
        sender,
        clock=FixedClock(NOW),
        sweep_seconds=60,
        health=HealthTracker("bot"),
        counters=new_counters() if counters is None else counters,
        max_attempts=2,
        retry_gap_seconds=0,
    )


async def notice(session_factory) -> int:
    async with session_factory() as session:
        notice_id = await PaperNoticeRepository(session).add(
            PLAYER, NoticeKind.WAITING_NO_PRICE, "NVDA", NOW, NoticeFacts(side=TradeSide.BUY, shares=10)
        )
        await session.commit()
    return notice_id


async def row(session_factory) -> tuple:
    async with session_factory() as session:
        (stored,) = (await session.scalars(select(PaperNoticeRow))).all()
        return Delivery(stored.delivery), stored.message_id, stored.post_attempts


def refusal(kind: type[discord.HTTPException]) -> discord.HTTPException:
    return kind(SimpleNamespace(status=403, reason="Forbidden"), "Cannot send messages to this user")


async def test_a_notice_is_sent_to_its_player_once(session_factory):
    await notice(session_factory)
    sender, counters = FakeDMs(), new_counters()
    worker = delivery(session_factory, sender, counters)

    await worker.deliver()
    await worker.deliver()
    await delivery(session_factory, sender).deliver()  # as after a restart

    assert sender.sent == [(PLAYER, TEXT)]
    assert await row(session_factory) == (Delivery.POSTED, 101, 0)
    assert counters["paper_dms_sent_total"] == 1


async def test_a_player_who_blocks_direct_messages_breaks_nothing(session_factory):
    await notice(session_factory)
    sender = FakeDMs()
    sender.failure = refusal(discord.Forbidden)

    await delivery(session_factory, sender).deliver()

    assert await row(session_factory) == (Delivery.STALE, None, 0)


async def test_a_failed_send_is_tried_again_up_to_the_cap(session_factory):
    await notice(session_factory)
    sender = FakeDMs()
    sender.failure = ConnectionError("down")
    counters = new_counters()
    worker = delivery(session_factory, sender, counters)

    for _ in range(3):
        await worker.deliver()
    assert counters["paper_dms_abandoned_total"] == 1

    assert await row(session_factory) == (Delivery.SENDING, None, 2)


@pytest.mark.parametrize(("found", "sends"), [(55, 0), (None, 1)])
async def test_a_notice_found_still_sending_is_looked_up_before_it_is_sent(session_factory, found, sends):
    notice_id = await notice(session_factory)
    async with session_factory() as session:
        assert await PaperNoticeRepository(session).mark_sending(notice_id, TEXT)
        await session.commit()
    sender = FakeDMs()
    sender.found = found

    await delivery(session_factory, sender).deliver()

    assert len(sender.sent) == sends
    assert await row(session_factory) == (Delivery.POSTED, found or 100 + notice_id, 0)


async def test_a_history_that_cannot_be_read_sends_nothing(session_factory):
    notice_id = await notice(session_factory)
    async with session_factory() as session:
        await PaperNoticeRepository(session).mark_sending(notice_id, TEXT)
        await session.commit()
    sender = FakeDMs()
    sender.failure = ConnectionError("down")

    await delivery(session_factory, sender).deliver()

    assert sender.sent == [] and await row(session_factory) == (Delivery.SENDING, None, 1)


async def test_a_notice_carries_exact_money(session_factory):
    async with session_factory() as session:
        repo = PaperNoticeRepository(session)
        facts = NoticeFacts(
            side=TradeSide.BUY, shares=1, price=Decimal("0.1001"), short_by=Decimal("0.0001")
        )
        await repo.add(PLAYER, NoticeKind.WAITING_NOT_ENOUGH_CASH, "NVDA", NOW, facts)
        await session.commit()
        (stored,) = await repo.since(PLAYER, NOW)

    assert stored.facts == facts


async def test_the_discord_adapter_sends_to_the_players_direct_messages_and_finds_them_again():
    sent: list[tuple[str, dict]] = []
    others = SimpleNamespace(id=3, content="line", author=SimpleNamespace(id=99))  # recorded already
    theirs = SimpleNamespace(id=4, content="line", author=SimpleNamespace(id=PLAYER))
    mine = SimpleNamespace(id=5, content="line", author=SimpleNamespace(id=99))

    async def history(**_kwargs):
        for message in (others, theirs, mine):
            yield message

    async def send(content, **kwargs):
        sent.append((content, kwargs))
        return SimpleNamespace(id=11)

    dm = SimpleNamespace(send=send, history=history)

    async def create_dm():
        return dm

    async def fetch_user(player_id):
        assert player_id == PLAYER
        return SimpleNamespace(dm_channel=None, create_dm=create_dm)

    client = SimpleNamespace(get_user=lambda _id: None, fetch_user=fetch_user)
    sender = DiscordNoticeSender(client, 99)  # type: ignore[arg-type]

    assert await sender.send_dm(PLAYER, "@everyone", notice_id=12) == 11
    assert await sender.find_dm(PLAYER, "line", NOW, {3}) == 5
    ((content, options),) = sent
    assert (content, options["nonce"]) == ("@everyone", "notice-12")
    assert options["allowed_mentions"].to_dict() == discord.AllowedMentions.none().to_dict()


async def test_a_closed_position_is_sent_with_the_price_and_its_moment(session_factory):
    async with session_factory() as session:
        await PaperNoticeRepository(session).add(
            PLAYER,
            NoticeKind.POSITION_CLOSED,
            "GONE",
            NOW,
            NoticeFacts(shares=1, price=Decimal("0.5"), price_day=NOW.date(), price_at=NOW, waiting_cancelled=True),
        )
        await session.commit()
    sender = FakeDMs()

    await delivery(session_factory, sender).deliver()

    unix = int(NOW.timestamp())
    assert sender.sent == [
        (
            PLAYER,
            "GONE is no longer listed, so your 1 share was closed at $0.5000, its last stored price "
            f"(as of <t:{unix}:f> (<t:{unix}:R>)). You received $0.50 in cash. Any trade you had waiting in GONE was cancelled.",
        )
    ]


async def test_a_waiting_trade_in_a_stock_no_longer_listed_is_sent_as_cancelled(session_factory):
    async with session_factory() as session:
        await PaperNoticeRepository(session).add(
            PLAYER, NoticeKind.WAITING_NOT_LISTED, "GONE", NOW, NoticeFacts(side=TradeSide.BUY, shares=10)
        )
        await session.commit()
    sender = FakeDMs()

    await delivery(session_factory, sender).deliver()

    assert sender.sent == [(PLAYER, "Your waiting buy of 10 GONE was cancelled: GONE is no longer listed.")]
