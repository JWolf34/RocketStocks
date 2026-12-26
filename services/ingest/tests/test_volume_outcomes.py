"""Volume surge's Outcomes, Track records and launch test, over a real database, the real
exchange calendar and synthetic readings and bars. The volume curve is made up for the
arithmetic: a day's volume spread evenly over the session, so a normal of 100,000 is 7,692
by 10:00 (3x: 23,077) and 11,538 by 10:15 (3x: 34,615)."""

import re
from collections.abc import Sequence
from datetime import UTC, date, datetime, timedelta

import pytest
import time_machine
from sqlalchemy import func, select

from rs_analysis.outcomes import HORIZONS
from rs_analysis.popularity_surge import RULE_VERSION as POPULARITY_VERSION
from rs_domain import (
    EASTERN,
    POPULARITY_SURGE,
    VOLUME_SURGE,
    Alert,
    Candidate,
    IntradayReading,
    PopularityOrigin,
    PopularitySnapshot,
    ReadingOrigin,
    StoredDailyBar,
    UniverseCounts,
    UniverseListing,
    UniverseSnapshot,
    Verdict,
    VolumeKind,
)
from rs_ingest.measured_triggers import measured_triggers
from rs_ingest.outcomes import refresh_outcomes
from rs_ingest.tools import volume_launch_test
from rs_ingest.tools.volume_launch_test import Variables, launch_report
from rs_ingest.volume_surge import VolumeSurgeSettings
from rs_persistence import (
    AlertRepository,
    AlertRow,
    CandidateRepository,
    CandidateRow,
    DailyBarRepository,
    IntradayRepository,
    OutcomeRow,
    PopularityRepository,
    TrackRecordRow,
    UniverseRepository,
)
from rs_sources import ExchangeCalendar

CALENDAR = ExchangeCalendar()
EVEN_CURVE = ((1.0, 1.0),)
SESSIONS = tuple(CALENDAR.sessions_in_range(date(2025, 6, 2), date(2026, 8, 28)))
TUESDAY = date(2026, 7, 7)
WEDNESDAY = date(2026, 7, 8)
NOW = datetime(2026, 8, 28, 22, 0, tzinfo=UTC)


class FakeClock:
    def now(self) -> datetime:
        return NOW


def at(hour: int, minute: int = 0, day: date = TUESDAY) -> datetime:
    return datetime(day.year, day.month, day.day, hour, minute, tzinfo=EASTERN).astimezone(UTC)


def reading(symbol: str, mark: datetime, price: float, volume: int) -> IntradayReading:
    return IntradayReading(
        polled_at=mark,
        symbol=symbol,
        price=price,
        previous_close=100.0 if symbol == "SPY" else 20.0,
        volume=volume,
        quote_time=mark,
        origin=ReadingOrigin.BACKFILLED,
        volume_scale=1.0,
    )


def bars(symbol: str, hit_day: date, *, after_close: float = 20.0, volume: int = 100_000) -> list[StoredDailyBar]:
    """A stock at 20 with a typical daily move of about 3% up to `hit_day`; every session
    after it opens at 20 and closes at `after_close`."""
    swing = (1.0, 1.02, 1.02, 1.0)
    made = []
    for n, day in enumerate(reversed([day for day in SESSIONS if day <= hit_day])):
        close = 100.0 if symbol == "SPY" else 20.0 * swing[n % 4]
        made.append((day, close, close))
    later = 100.0 if symbol == "SPY" else after_close
    opened = 100.0 if symbol == "SPY" else 20.0
    made += [(day, opened, later) for day in SESSIONS if day > hit_day]
    return [
        StoredDailyBar(
            symbol=symbol,
            session_date=day,
            open=open_,
            high=max(open_, close),
            low=min(open_, close),
            close=close,
            volume=volume,
            fetched_at=NOW,
            adjusted=True,
        )
        for day, open_, close in made
    ]


async def store(
    session_factory, stored_bars: Sequence[StoredDailyBar], readings: Sequence[IntradayReading]
) -> None:
    symbols = sorted({bar.symbol for bar in stored_bars} - {"SPY"})
    listings = tuple(
        UniverseListing(
            symbol=symbol,
            security_name=f"{symbol} Inc. - Common Stock",
            exchange="Q",
            etf=False,
            financial_status="N",
            cqs_symbol=None,
            nasdaq_symbol=None,
            optionable=False,
        )
        for symbol in symbols
    )
    async with session_factory() as session:
        await UniverseRepository(session).save(
            UniverseSnapshot(
                snapshot_date=date(2026, 7, 6),
                as_of=at(18, 5, date(2026, 7, 6)),
                counts=UniverseCounts(nasdaq_listed=len(listings), other_listed=0, options_symbols=0, cboe_symbols=0),
                optionable_carried=False,
                listings=listings,
            )
        )
        await DailyBarRepository(session).insert_many(stored_bars)
        await IntradayRepository(session).insert_readings(readings)
        await session.commit()


async def candidate(session_factory, symbol: str, hit_at: datetime, fired: list[str], verdict: Verdict) -> None:
    async with session_factory() as session:
        await CandidateRepository(session).insert(
            Candidate(
                trigger=VOLUME_SURGE,
                rule_version="1",
                symbol=symbol,
                hit_at=hit_at,
                inputs={"fired": fired},
                verdict=verdict,
                decided_at=hit_at + timedelta(seconds=20),
            )
        )
        await session.commit()


async def posted_alert(
    session_factory, symbol: str, trigger: str, hit_at: datetime, posted_at: datetime, *, reply_to: int | None = None
) -> int:
    async with session_factory() as session:
        repo = AlertRepository(session)
        alert_id = await repo.insert(
            Alert(symbol=symbol, trigger=trigger, triggered_at=hit_at, rule_version="1" if trigger == VOLUME_SURGE else "2", reply_to=reply_to)
        )
        await repo.mark_posted(alert_id, 1, posted_at)
        await session.commit()
    return alert_id


async def nightly(session_factory) -> None:
    for measured_trigger in measured_triggers(CALENDAR, VolumeSurgeSettings(), EVEN_CURVE):
        await refresh_outcomes(session_factory, CALENDAR, FakeClock(), measured_trigger)


async def one_day(session_factory) -> None:
    """Tuesday's stocks: each hits at 10:00 (but LATE, at the close) and closes the day at 21."""
    stocks = ("VOL", "MOV", "LATE", "GAP", "BOTH", "POSTED")
    stored_bars = bars("SPY", TUESDAY)
    for symbol in stocks:
        stored_bars += bars(symbol, TUESDAY, after_close=24.0)
    readings = [reading("SPY", at(10, 0), 100.0, 1), reading("SPY", at(10, 15), 100.0, 1)]
    readings += [reading("SPY", at(11, 15), 100.0, 1), reading("SPY", at(16, 0), 101.0, 1)]

    def day_of(symbol: str, *marks: tuple[datetime, float, int]) -> None:
        readings.extend(reading(symbol, mark, price, volume) for mark, price, volume in marks)

    # A price move later in the day does not change the kind the first hit gave the case.
    day_of("VOL", (at(10), 20.0, 40_000), (at(10, 15), 20.0, 41_000), (at(11), 23.0, 90_000), (at(16), 21.0, 90_000))
    day_of("MOV", (at(10), 23.0, 40_000), (at(10, 15), 23.0, 41_000), (at(16), 22.0, 50_000))
    day_of("LATE", (at(10), 20.0, 1_000), (at(16), 20.0, 400_000))
    day_of("GAP", (at(10), 20.0, 40_000), (at(11), 20.0, 60_000), (at(16), 21.0, 60_000))
    day_of("BOTH", (at(10), 20.0, 40_000), (at(10, 15), 20.0, 41_000), (at(16), 21.0, 50_000))
    day_of("POSTED", (at(10), 20.0, 40_000), (at(11), 23.0, 90_000), (at(11, 15), 22.0, 91_000), (at(16), 21.0, 92_000))
    await store(session_factory, stored_bars, readings)


async def test_the_nightly_job_keeps_a_track_record_for_each_kind(session_factory):
    await one_day(session_factory)
    # The second hit posted: the case is that hit's kind, timed at its post.
    await candidate(session_factory, "POSTED", at(10), ["unusual_volume"], Verdict.BELOW_BAR)
    await candidate(session_factory, "POSTED", at(11), ["unusual_volume", "price_move"], Verdict.POSTED)
    await posted_alert(session_factory, "POSTED", VOLUME_SURGE, at(11), at(11, 1))
    # Another Trigger's Alert on the stock, and this Trigger's reply to it: neither times the case.
    first = await posted_alert(session_factory, "BOTH", POPULARITY_SURGE, at(9, 45), at(9, 46))
    await candidate(session_factory, "BOTH", at(10), ["unusual_volume"], Verdict.REPLY)
    await posted_alert(session_factory, "BOTH", VOLUME_SURGE, at(10), at(10, 30), reply_to=first)

    await nightly(session_factory)

    async with session_factory() as session:
        outcomes = list(await session.scalars(select(OutcomeRow).where(OutcomeRow.trigger == VOLUME_SURGE)))
        records = list(
            await session.scalars(
                select(TrackRecordRow).order_by(TrackRecordRow.trigger, TrackRecordRow.kind, TrackRecordRow.horizon)
            )
        )
    cases = {row.symbol: (row.kind, row.hit_at, row.case_at, row.live) for row in outcomes}
    assert cases == {
        "VOL": ("volume_only", at(10), at(10), False),
        "MOV": ("price_move", at(10), at(10), False),
        "LATE": ("volume_only", at(16), at(16), False),
        "GAP": ("volume_only", at(10), at(10), False),
        "BOTH": ("volume_only", at(10), at(10), True),
        "POSTED": ("price_move", at(10), at(11, 1), True),
    }
    assert {(row.entry_session, row.kind) for row in outcomes if row.horizon == 1} == {
        (WEDNESDAY, "volume_only"),
        (WEDNESDAY, "price_move"),
    }
    volume = [r for r in records if r.trigger == VOLUME_SURGE]
    assert [(r.kind, r.horizon, r.cases, r.live_cases, r.outcomes) for r in volume] == [
        *(("price_move", horizon, 2, 1, 2) for horizon in HORIZONS),
        *(("volume_only", horizon, 4, 1, 4) for horizon in HORIZONS),
    ]
    # VOL and BOTH: 20 at 10:15 to 21 at the close, +5% against SPY's +1%. LATE hit on the last
    # reading and GAP has no reading at 10:15.
    moved, only = volume[0], volume[-1]
    assert (only.rest_of_day_cases, only.rest_of_day_share_beating) == (2, 1.0)
    assert only.rest_of_day_median_excess == pytest.approx(0.04)
    # MOV: 23 to 22; POSTED: from 11:15, after its post, 22 to 21; both less SPY's +1%.
    assert (moved.rest_of_day_cases, moved.rest_of_day_share_beating) == (2, 0.0)
    assert moved.rest_of_day_median_excess == pytest.approx(((22 / 23 - 1.01) + (21 / 22 - 1.01)) / 2)
    # Each kind stores the spreads behind its own shares.
    for record in volume:
        assert sum(record.case_sizes[4:]) == pytest.approx(record.share_at_2x)
        assert sum(record.ordinary_sizes[4:]) == pytest.approx(record.ordinary_share)
        assert sum(record.case_sizes) == pytest.approx(1) == sum(record.ordinary_sizes)
    # Popularity keeps its one Track record, with no rest of the day.
    popularity = [r for r in records if r.trigger == POPULARITY_SURGE]
    assert [(r.kind, r.horizon, r.rest_of_day_cases, r.rest_of_day_median_excess) for r in popularity] == [
        ("", horizon, 0, None) for horizon in HORIZONS
    ]


async def test_popularitys_cases_are_not_touched_by_volume_surge_on_the_stock(session_factory):
    await one_day(session_factory)
    async with session_factory() as session:
        await PopularityRepository(session).insert_many(
            [
                PopularitySnapshot(
                    polled_at=at(9, 45),
                    ticker="VOL",
                    rank=100,
                    mentions=60,
                    upvotes=0,
                    rank_24h_ago=None,
                    mentions_24h_ago=20,
                    fetched_at=at(9, 46),
                    origin=PopularityOrigin.V1_IMPORT,
                )
            ]
        )
        await session.commit()

    await nightly(session_factory)

    async with session_factory() as session:
        rows = list(await session.scalars(select(OutcomeRow).where(OutcomeRow.symbol == "VOL", OutcomeRow.horizon == 1)))
    assert {(row.trigger, row.kind, row.case_at) for row in rows} == {
        (POPULARITY_SURGE, "", at(9, 45)),
        (VOLUME_SURGE, "volume_only", at(10)),
    }


async def test_a_withheld_volume_hit_then_a_price_move_that_posts_is_a_price_move_case(session_factory):
    await one_day(session_factory)
    # Volume-only hits are not posting, so the first hit is withheld; the price move posts.
    await candidate(session_factory, "POSTED", at(10), ["unusual_volume"], Verdict.WITHHELD)
    await candidate(session_factory, "POSTED", at(11), ["unusual_volume", "price_move"], Verdict.POSTED)
    first = await posted_alert(session_factory, "POSTED", VOLUME_SURGE, at(11), at(11, 1))
    # A Popularity hit announced only as a reply on that Alert does not time Popularity's case.
    async with session_factory() as session:
        await CandidateRepository(session).insert(
            Candidate(
                trigger=POPULARITY_SURGE,
                rule_version=POPULARITY_VERSION,
                symbol="POSTED",
                hit_at=at(11, 30),
                inputs={"fired": ["mention_surge"]},
                verdict=Verdict.REPLY,
                decided_at=at(11, 30),
            )
        )
        await session.commit()
    await posted_alert(session_factory, "POSTED", POPULARITY_SURGE, at(11, 30), at(11, 31), reply_to=first)

    await nightly(session_factory)

    async with session_factory() as session:
        rows = list(await session.scalars(select(OutcomeRow).where(OutcomeRow.symbol == "POSTED", OutcomeRow.horizon == 1)))
    assert {(row.trigger, row.kind, row.hit_at, row.case_at) for row in rows} == {
        (VOLUME_SURGE, "price_move", at(10), at(11, 1)),
        (POPULARITY_SURGE, "", at(11, 30), at(11, 30)),
    }


# --- the launch test ----------------------------------------------------------------------


async def two_days(session_factory) -> None:
    """On each of two days, 16 stocks that move 15% as they hit and jump 20% a session after,
    and 16 on volume alone that stay flat. The movers also hit at 9:45; half of the flat ones
    are no longer unusual at 10:15."""
    stored_bars = bars("SPY", TUESDAY)
    readings: list[IntradayReading] = []
    for day, prefix in ((TUESDAY, "T"), (WEDNESDAY, "W")):
        readings += [reading("SPY", at(hour, minute, day), 100.0, 1) for hour, minute in ((9, 45), (10, 0), (10, 15), (16, 0))]
        for n in range(16):
            mover, flat = f"{prefix}P{n:02}", f"{prefix}V{n:02}"
            stored_bars += bars(mover, day, after_close=24.0) + bars(flat, day)
            readings += [
                reading(mover, at(9, 45, day), 23.0, 20_000),
                reading(mover, at(10, 0, day), 23.0, 40_000),
                reading(mover, at(10, 15, day), 23.0, 41_000),
                reading(flat, at(10, 0, day), 20.0, 25_000),
                reading(flat, at(10, 15, day), 20.0, 25_000 if n % 2 else 40_000),
                reading(flat, at(16, 0, day), 20.0, 60_000),
            ]
    await store(session_factory, stored_bars, readings)


async def report(
    session_factory, *, hits_only: bool = False, settings: VolumeSurgeSettings | None = None
) -> str:
    return await launch_report(
        session_factory, CALENDAR, FakeClock(), settings or VolumeSurgeSettings(), EVEN_CURVE, hits_only=hits_only
    )


def rows(text: str, start: str) -> list[list[str]]:
    """The words of each line of `text` that starts with `start`."""
    return [line.split() for line in text.splitlines() if line.split()[: len(start.split())] == start.split()]


async def test_the_command_reports_hits_and_passes_or_fails_each_kind(session_factory):
    await two_days(session_factory)

    text = await report(session_factory)

    assert "2 sessions with readings, 2026-07-07 to 2026-07-08" in text
    # Volume only, then price move: median / mean stocks a session.
    assert rows(text, "3x* 2x*") == [["3x*", "2x*", *["16", "/", "16.0"] * 3]]
    # 25,000 is 3.25x the normal by 10:00, so no flat stock is left at 4x.
    assert rows(text, "4x 2x*") == [["4x", "2x*", "0", "/", "0.0", *["16", "/", "16.0"] * 2]]
    assert rows(text, "15 min price") == [["15", "min", "price", "move", "16", "/", "16.0", "100%", "of", "32"]]
    assert rows(text, "30 min volume") == [["30", "min", "volume", "only", "16", "/", "16.0", "50%", "of", "32"]]
    one_day_rows = rows(text, "1d")
    assert [row[1:4] for row in one_day_rows] == [["32", "0.0%", "0.0%"], ["32", "100.0%", "0.0%"]]
    assert "volume only: FAIL" in text and "price move: PASS" in text
    assert "Volume only fails: withhold it, and only price moves post." in text
    # Safe to paste: no stock is named.
    assert not re.search(r"\b[TW][PV]\d\d\b", text)


def test_a_price_move_after_a_volume_only_first_hit_is_counted_as_a_price_move_at_any_time():
    def hit(mark: datetime, move_multiple: float) -> volume_launch_test.Reading:
        return volume_launch_test.Reading(mark, 40_000, 10_000.0, move_multiple, ())

    replayed = volume_launch_test.Replayed(
        (TUESDAY,), {("LATE", TUESDAY): [hit(at(10), 0.5), hit(at(11), 2.5)]}, CALENDAR
    )
    start = timedelta(minutes=30)

    assert replayed.per_day(replayed.first_hits(start), 2.0, VolumeKind.PRICE_MOVE) == [0]
    assert replayed.price_moved(start, 3.0, 2.0) == [1]
    assert replayed.price_moved(start, 3.0, 3.0) == [0]


async def test_the_posting_settings_do_not_change_what_is_tested(session_factory):
    await two_days(session_factory)

    posting = VolumeSurgeSettings(posting=True, volume_only_posting=False)

    assert await report(session_factory, settings=posting) == await report(session_factory)


async def test_the_tuning_part_shows_no_outcomes(session_factory):
    await two_days(session_factory)

    text = await report(session_factory, hits_only=True)

    assert "Stocks hit a session" in text
    assert "LAUNCH TEST" not in text and "PASS" not in text and "FAIL" not in text
    assert text in await report(session_factory)


async def test_a_stock_alerted_by_both_triggers_is_tested_at_its_own_hit(session_factory):
    await two_days(session_factory)
    first = await posted_alert(session_factory, "TV00", POPULARITY_SURGE, at(9, 45), at(9, 46))
    await candidate(session_factory, "TV00", at(10), ["unusual_volume"], Verdict.REPLY)
    await posted_alert(session_factory, "TV00", VOLUME_SURGE, at(10), at(10, 1), reply_to=first)

    text = await report(session_factory)

    # Still one volume-only case of its own among the 32, entered the session after its hit.
    assert [row[1] for row in rows(text, "1d")] == ["32", "32"]


async def test_without_readings_the_command_says_so(session_factory):
    assert await report(session_factory) == "No intraday readings are stored; run the backfill first."


@time_machine.travel(NOW, tick=False)
async def test_the_command_reads_the_database_and_writes_nothing(session_factory, migrated_db_url, monkeypatch):
    await two_days(session_factory)
    monkeypatch.setattr(volume_launch_test, "VOLUME_CURVE", EVEN_CURVE)
    monkeypatch.setenv("RS_DB_URL", migrated_db_url)

    text = await volume_launch_test._run(Variables(), False)  # type: ignore[call-arg]

    assert "price move: PASS" in text
    async with session_factory() as session:
        for table in (CandidateRow, AlertRow, OutcomeRow, TrackRecordRow):
            assert await session.scalar(select(func.count()).select_from(table)) == 0


def test_the_command_needs_a_volume_curve(monkeypatch, capsys):
    monkeypatch.setattr(volume_launch_test, "VOLUME_CURVE", ())
    monkeypatch.setenv("RS_DB_URL", "postgresql+psycopg://nobody:x@127.0.0.1:1/none")

    assert volume_launch_test.main([]) == 1
    assert "No volume curve" in capsys.readouterr().err


def test_the_command_needs_a_database_url(monkeypatch, tmp_path, capsys):
    monkeypatch.delenv("RS_DB_URL", raising=False)
    monkeypatch.chdir(tmp_path)

    assert volume_launch_test.main([]) == 2
    assert "RS_DB_URL" in capsys.readouterr().err
