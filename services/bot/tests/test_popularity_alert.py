"""A Popularity Alert from its stored row to the post: the facts read as of its poll, over a
real database, and delivery's recovery by the marker."""

import math
from datetime import timedelta

import discord

from rs_bot.counters import new_counters
from rs_bot.render import Post
from rs_bot.sweep import SweepWorker
from rs_bot.testing import CHANNEL, HIT, FakeDiscord, FixedClock, surge_alert
from rs_domain import (
    FactUnavailable,
    PopularityOrigin,
    PopularitySnapshot,
    PriceMoveFact,
    StoredDailyBar,
    SurgeFacts,
    TrackRecord,
    UniverseCounts,
    UniverseListing,
    UniverseSnapshot,
    eastern_day_start,
)
from rs_observability import HealthTracker
from rs_persistence import (
    AlertRepository,
    DailyBarRepository,
    PopularityRepository,
    TrackRecordRepository,
    UniverseRepository,
)
from rs_sources.calendar import ExchangeCalendar

DAY = HIT.date()  # Monday; the session before is Thursday, July 2
SESSIONS = ExchangeCalendar().sessions_in_range(DAY - timedelta(days=300), DAY - timedelta(days=1))


def _alert(quote_time=HIT):
    facts = SurgeFacts(
        price_move=PriceMoveFact(last_price=12.5, previous_close=10.0, change_pct=25.0, quote_time=quote_time),
        next_earnings=FactUnavailable(reason="no upcoming earnings date found"),
    )
    return surge_alert(facts)


def _snapshot(at, mentions: int, rank: int = 50) -> PopularitySnapshot:
    return PopularitySnapshot(
        polled_at=at,
        ticker="GME",
        rank=rank,
        mentions=mentions,
        upvotes=1,
        rank_24h_ago=None,
        mentions_24h_ago=None,
        fetched_at=at,
        origin=PopularityOrigin.LIVE,
    )


def _bar(symbol: str, day, close: float, fetched_at=None) -> StoredDailyBar:
    return StoredDailyBar(
        symbol=symbol,
        session_date=day,
        open=close,
        high=close,
        low=close,
        close=close,
        volume=1_000,
        fetched_at=fetched_at or HIT - timedelta(days=1),
        adjusted=True,
    )


def _universe(name: str, as_of) -> UniverseSnapshot:
    return UniverseSnapshot(
        snapshot_date=as_of.date(),
        as_of=as_of,
        counts=UniverseCounts(nasdaq_listed=1, other_listed=1, options_symbols=1, cboe_symbols=1),
        optionable_carried=False,
        listings=(
            UniverseListing(
                symbol="GME",
                security_name=name,
                exchange="Q",
                etf=False,
                financial_status=None,
                cqs_symbol=None,
                nasdaq_symbol=None,
                optionable=True,
            ),
        ),
    )


def _record(computed_at, cases: int = 90) -> TrackRecord:
    return TrackRecord(
        trigger="popularity_surge",
        rule_version="1",
        horizon=5,
        computed_at=computed_at,
        cases=cases,
        live_cases=3,
        outcomes=77,
        share_at_2x=0.25,
        ordinary_share=0.07,
        median_multiple=0.9,
        median_excess=-0.012,
    )


async def _store(session_factory, *, snapshots=(), bars=(), universe=None, records=()) -> None:
    async with session_factory() as session:
        if snapshots:
            await PopularityRepository(session).insert_many(list(snapshots))
        if bars:
            await DailyBarRepository(session).insert_many(list(bars))
        if universe:
            await UniverseRepository(session).save(universe)
        if records:
            await TrackRecordRepository(session).upsert(list(records))
        await session.commit()


async def _history(session_factory) -> None:
    """Three months of polls, 40 mentions a day lately, and a price that swings 1% a day."""
    polls = [_snapshot(eastern_day_start(DAY - timedelta(days=100)), 10)]
    for back in range(14, 0, -1):
        start = eastern_day_start(DAY - timedelta(days=back))
        polls += [_snapshot(start + timedelta(minutes=30 * n), 40) for n in range(4)]
    polls.append(_snapshot(HIT, 100, rank=5))
    closes = [10.0 * (1 + 0.01 * (n % 2)) for n in range(len(SESSIONS))]
    bars = [_bar("GME", day, close) for day, close in zip(SESSIONS, closes, strict=True)]
    bars += [_bar("SPY", day, 500.0 + math.sin(n) * 0.01) for n, day in enumerate(SESSIONS)]
    await _store(
        session_factory,
        snapshots=polls,
        bars=bars,
        universe=_universe("GameStop Corp", HIT - timedelta(days=1)),
    )


def _worker(session_factory, fake: FakeDiscord, **options) -> SweepWorker:
    return SweepWorker(
        session_factory,
        fake,
        clock=FixedClock(),
        sweep_seconds=60,
        health=HealthTracker("bot"),
        counters=new_counters(),
        calendar=ExchangeCalendar(),
        **options,
    )


async def _insert(session_factory) -> int:
    async with session_factory() as session:
        alert_id = await AlertRepository(session).insert(_alert())
        await session.commit()
    return alert_id


async def _posted(session_factory) -> str:
    fake = FakeDiscord()
    await _insert(session_factory)
    await _worker(session_factory, fake).sweep()
    (message,) = fake.messages
    assert message.post.layout is not None
    return message.text


async def test_an_alert_shows_the_facts_read_as_of_its_poll(session_factory):
    await _history(session_factory)
    await _store(session_factory, records=[_record(HIT - timedelta(hours=12))])

    text = await _posted(session_factory)

    assert "**GME** · GameStop Corp" in text
    assert "**Mentions are at a three-month high; the price has made a notable move, up 25.0%.**" in text
    assert "100 mentions, 2.5x its normal 40" in text
    assert "its typical daily move of 1." in text
    assert "Session before (Thu Jul 2): " in text
    assert "25% of 77 cases moved 2x typical or more in 5 days" in text


async def test_a_quote_stamped_on_a_closed_day_is_the_last_sessions_move(session_factory):
    await _history(session_factory)
    async with session_factory() as session:
        await AlertRepository(session).insert(_alert(quote_time=HIT - timedelta(days=1)))  # a Sunday
        await session.commit()
    fake = FakeDiscord()

    await _worker(session_factory, fake).sweep()

    (message,) = fake.messages
    assert "Session before (Wed Jul 1): " in message.text  # not the Thursday whose move the quote carries


async def test_nothing_newer_than_the_poll_is_shown(session_factory):
    await _history(session_factory)
    later = HIT + timedelta(minutes=1)
    await _store(
        session_factory,
        snapshots=[_snapshot(later, 9_999, rank=1)],
        bars=[_bar("GME", DAY, 99.0, fetched_at=later), _bar("SPY", DAY, 900.0, fetched_at=later)],
        universe=_universe("Renamed Later Inc", later),
    )

    text = await _posted(session_factory)

    assert "9,999" not in text and "Renamed Later" not in text
    assert "GameStop Corp" in text and "Highest day in three months: 100 mentions" in text
    assert "Session before (Thu Jul 2): " in text


async def test_a_track_record_measured_after_the_poll_is_not_shown(session_factory):
    await _history(session_factory)
    await _store(session_factory, records=[_record(HIT + timedelta(minutes=1), cases=4_321)])

    text = await _posted(session_factory)

    assert "4,321" not in text and "4321" not in text and "25% of" not in text
    assert "the Track record was re-measured after this Alert's poll" in text


async def test_a_fact_that_cannot_be_read_does_not_stop_the_alert(session_factory, monkeypatch):
    async def broken(*args, **kwargs):
        raise RuntimeError("planted read fault")

    await _history(session_factory)
    monkeypatch.setattr("rs_bot.alert_facts.daily_mentions", broken)

    text = await _posted(session_factory)

    assert "100 mentions, and their history could not be read" in text
    assert "GameStop Corp" in text


async def test_with_nothing_stored_every_missing_fact_says_why(session_factory):
    text = await _posted(session_factory)

    for said in (
        "100 mentions, with too little history to say what's normal",
        "typical daily move n/a: under 120 earlier sessions to say what is typical",
        "Session before (Thu Jul 2): n/a: no bar stored for",
        "Not measured yet for this Trigger version.",
        "unavailable: no upcoming earnings date found",
    ):
        assert said in text


async def test_an_alert_sent_but_not_recorded_is_found_by_its_marker(session_factory):
    alert_id = await _insert(session_factory)
    fake = FakeDiscord()
    fake.fail_after_posting = [ConnectionError("lost")]
    worker = _worker(session_factory, fake, retry_gap_seconds=0)

    await worker.sweep()
    await worker.sweep()

    (message,) = fake.messages
    assert worker.counters["posts_reconciled_total"] == 1
    assert message.post.layout is not None and message.post.layout.marker == f"alert #{alert_id}"


async def test_an_alert_posted_as_an_embed_before_the_layout_is_still_found(session_factory):
    alert_id = await _insert(session_factory)
    async with session_factory() as session:
        assert await AlertRepository(session).mark_sending(alert_id)
        await session.commit()
    fake = FakeDiscord()
    old = discord.Embed(title="GME").set_footer(text=f"alert #{alert_id} | popularity_surge v1")
    fake.plant(Post(old), None, where=CHANNEL)
    worker = _worker(session_factory, fake)

    await worker.sweep()

    assert len(fake.messages) == 1 and worker.counters["posts_reconciled_total"] == 1
