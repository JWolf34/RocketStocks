"""The Volume surge job against a real database and the real exchange calendar: a poll through
the real Schwab adapter over a fake schwab-py client, then the judging of what it stored. The
volume curve is made up for the arithmetic: a day's volume spread evenly over the session."""

import asyncio
import logging
from datetime import UTC, date, datetime, timedelta

import pytest
from sqlalchemy import select

from rs_analysis.intraday import SMALL_STOCK_VOLUME_CURVE, VOLUME_CURVE, share_traded
from rs_analysis.volume_surge import Floors
from rs_domain import (
    EASTERN,
    POPULARITY_SURGE,
    VOLUME_SURGE,
    EscalationPayload,
    IntradayPoll,
    IntradayReading,
    PostingChoice,
    ReadingOrigin,
    StoredDailyBar,
    UniverseCounts,
    UniverseListing,
    UniverseSnapshot,
    Verdict,
    VolumeSurgePayload,
)
from rs_ingest.alert_writer import AlertWriter
from rs_ingest.intraday_poll import poll_intraday
from rs_ingest.popularity_poll import PopularityPoll
from rs_ingest.rate_limit import RateLimiter
from rs_ingest.scoring import Scored
from rs_ingest.surge_facts import SurgeFactsGatherer
from rs_ingest.volume_surge import VolumeDetector, VolumeSurgeJob, VolumeSurgeSettings
from rs_observability import HealthTracker
from rs_persistence import (
    AlertRow,
    CandidateRepository,
    CandidateRow,
    DailyBarRepository,
    IntradayRepository,
    TriggerPostingRepository,
    UniverseRepository,
)
from rs_sources import ApeWisdomRow, ExchangeCalendar
from rs_sources.earnings import NextEarnings
from rs_sources.schwab import SchwabMarketData

CALENDAR = ExchangeCalendar()
EVEN_CURVE = ((1.0, 1.0),)

MONDAY = date(2026, 10, 19)
HALF_DAY = date(2026, 11, 27)  # closes 13:00 ET
SESSIONS = tuple(CALENDAR.sessions_in_range(date(2025, 9, 1), date(2026, 11, 25)))


def eastern(day: date, hour: int, minute: int) -> datetime:
    return datetime(day.year, day.month, day.day, hour, minute, tzinfo=EASTERN).astimezone(UTC)


TEN = eastern(MONDAY, 10, 0)
# 30 of 390 minutes have passed at 10:00, so a normal of 100,000 is 7,692 by then.
HEAVY = 40_000


class FakeClock:
    def __init__(self, now: datetime) -> None:
        self.current = now

    def now(self) -> datetime:
        return self.current


class FakeResponse:
    status_code = 200

    def __init__(self, payload) -> None:
        self._payload = payload

    def json(self):
        return self._payload


class FakeSchwab:
    """schwab-py's get_quotes over a scripted market: symbol -> (price, volume, quote age)."""

    def __init__(self, clock: FakeClock) -> None:
        self._clock = clock
        self.market: dict[str, tuple[float, int, timedelta]] = {}

    async def get_quotes(self, symbols):
        payload = {}
        for symbol in symbols:
            if symbol in self.market:
                price, volume, age = self.market[symbol]
                payload[symbol] = {
                    "quote": {
                        "lastPrice": price,
                        "closePrice": 100.0 if symbol == "SPY" else (0.5 if symbol == "CHEAP" else 20.0),
                        "totalVolume": volume,
                        "quoteTime": int((self._clock.now() - age).timestamp() * 1000),
                    }
                }
        return FakeResponse(payload)


def quoted(price: float = 20.0, volume: int = HEAVY, age: timedelta = timedelta(seconds=5)):
    return price, volume, age


class FakeEarnings:
    async def next_earnings(self, ticker: str, as_of: datetime) -> NextEarnings:
        return NextEarnings(date=date(2027, 2, 4), estimated=True)


async def _no_token_trouble(reason: str) -> None:
    raise AssertionError(reason)


class Reddit:
    """ApeWisdom's listing and a scorer that finds every Popularity hit Unusual."""

    def __init__(self, symbols) -> None:
        self.rows = [
            ApeWisdomRow(rank=40 + i, ticker=symbol, mentions=90, upvotes=1, mentions_24h_ago=20)
            for i, symbol in enumerate(symbols)
        ]
        # The bar target of each scoring.
        self.bar_targets: list[int] = []

    async def fetch_all(self):
        return self.rows

    async def score(self, events, *, bar_target):
        self.bar_targets.append(bar_target)
        return [Scored(raw_score=9.0, strength=0.99, bar=0.9) for _ in events]


class Market:
    """The stored market, the poll and the job that judges it."""

    def __init__(self, session_factory) -> None:
        self.session_factory = session_factory
        self.clock = FakeClock(TEN)
        self.schwab = FakeSchwab(self.clock)
        self.health = HealthTracker("ingest")
        self.listings: list[UniverseListing] = []

    def job(self, *, curve=EVEN_CURVE, settings: VolumeSurgeSettings | None = None) -> VolumeSurgeJob:
        return VolumeSurgeJob(
            session_factory=self.session_factory,
            calendar=CALENDAR,
            clock=self.clock,
            health=self.health,
            settings=settings or VolumeSurgeSettings(),
            gatherer=self.gatherer,
            curve=curve,
        )

    def gatherer(self) -> SurgeFactsGatherer:
        return SurgeFactsGatherer(
            quotes=lambda: SchwabMarketData(self.schwab, CALENDAR),
            limiter=RateLimiter(60_000),
            earnings=FakeEarnings(),
            on_token_dead=_no_token_trouble,
        )

    def popularity(self, *symbols: str, reddit: Reddit | None = None) -> PopularityPoll:
        """The Popularity poll that finds `symbols` surging."""
        reddit = reddit or Reddit(symbols)
        return PopularityPoll(
            source=reddit,
            session_factory=self.session_factory,
            clock=self.clock,
            writer=AlertWriter(self.session_factory),
            gatherer=self.gatherer,
            scorer=reddit,
        )

    async def choose(self, trigger: str, choice: PostingChoice) -> None:
        """What `/setup posting` stores."""
        async with self.session_factory() as session:
            await TriggerPostingRepository(session).set(trigger, choice)
            await session.commit()

    async def alerts(self) -> list[AlertRow]:
        async with self.session_factory() as session:
            return list(await session.scalars(select(AlertRow).order_by(AlertRow.id)))

    async def stock(
        self,
        symbol: str,
        *,
        name: str | None = None,
        etf: bool = False,
        close: float = 20.0,
        volume: int = 100_000,
        sessions: int = 200,
        before: date = MONDAY,
    ) -> None:
        """A listing with `sessions` daily bars before `before`, its close going up 2%, flat,
        down 2% and flat so it has a typical move of about 3%. With 200 or 60 bars the latest
        close is `close`."""
        self.listings.append(
            UniverseListing(
                symbol=symbol,
                security_name=name or f"{symbol} Inc. - Common Stock",
                exchange="Q",
                etf=etf,
                financial_status="N",
                cqs_symbol=None,
                nasdaq_symbol=None,
                optionable=False,
            )
        )
        swing = (1.0, 1.02, 1.02, 1.0)
        await self.bars(symbol, [close * swing[n % 4] for n in range(sessions)], volume, before)

    async def bars(self, symbol: str, closes: list[float], volume: int, before: date = MONDAY) -> None:
        days = [day for day in SESSIONS if day < before][-len(closes) :]
        bars = [
            StoredDailyBar(
                symbol=symbol,
                session_date=day,
                open=close,
                high=close,
                low=close,
                close=close,
                volume=volume,
                fetched_at=eastern(day, 20, 0),
                adjusted=True,
            )
            for day, close in zip(days, closes, strict=True)
        ]
        async with self.session_factory() as session:
            await DailyBarRepository(session).insert_many(bars)
            await session.commit()

    async def universe(self, day: date = date(2026, 10, 16)) -> None:
        async with self.session_factory() as session:
            await UniverseRepository(session).save(
                UniverseSnapshot(
                    snapshot_date=day,
                    as_of=eastern(day, 18, 5),
                    counts=UniverseCounts(
                        nasdaq_listed=len(self.listings), other_listed=0, options_symbols=0, cboe_symbols=0
                    ),
                    optionable_carried=False,
                    listings=tuple(self.listings),
                )
            )
            await session.commit()
        await self.bars("SPY", [100.0] * 260, 1_000_000, day + timedelta(days=3))

    async def poll(self, mark: datetime = TEN) -> None:
        self.clock.current = mark + timedelta(seconds=30)
        self.schwab.market.setdefault("SPY", quoted(100.0, 1_000_000))
        await poll_intraday(
            session_factory=self.session_factory,
            source=SchwabMarketData(self.schwab, CALENDAR),
            limiter=RateLimiter(60_000),
            calendar=CALENDAR,
            clock=self.clock,
            health=self.health,
        )

    async def history(
        self,
        symbol: str,
        days: int = 10,
        *,
        volume: int = HEAVY,
        scale: float | None = 1.0,
        market_scale: float | None = 1.0,
    ) -> None:
        """Backfilled readings at 10:00 of the `days` sessions before MONDAY: each a hit of
        `symbol`, and SPY at every mark of the day."""
        async with self.session_factory() as session:
            repository = IntradayRepository(session)
            for n, day in enumerate([day for day in SESSIONS if day < MONDAY][-days:]):
                opens = CALENDAR.session_open(day)
                readings = [
                    backfilled("SPY", opens + timedelta(minutes=15 * k), 100.0, 1, market_scale) for k in range(1, 27)
                ]
                readings.append(backfilled(symbol, eastern(day, 10, 0), 20.0, volume + 1_000 * n, scale))
                await repository.insert_readings(readings)
            await session.commit()

    async def candidates(self) -> dict[tuple[str, datetime], CandidateRow]:
        async with self.session_factory() as session:
            rows = await session.scalars(select(CandidateRow))
            return {(row.symbol, row.hit_at): row for row in rows}


def backfilled(
    symbol: str, mark: datetime, price: float, volume: int, scale: float | None = 1.0
) -> IntradayReading:
    return IntradayReading(
        polled_at=mark,
        symbol=symbol,
        price=price,
        previous_close=price,
        volume=volume,
        quote_time=mark,
        origin=ReadingOrigin.BACKFILLED,
        volume_scale=scale,
    )


@pytest.fixture
def market(session_factory) -> Market:
    return Market(session_factory)


async def test_a_poll_is_judged_and_every_hit_stored_withheld(market, notices):
    await market.stock("QUIET")
    await market.stock("STILL")
    await market.stock("MOVED")
    await market.stock("SMALL")
    await market.stock("PRICEONLY")
    await market.stock("WARR", name="Example Corp. - Warrant")
    await market.stock("FUND", etf=True)
    await market.stock("CHEAP", close=0.5, volume=10_000_000)
    await market.stock("THIN", volume=10_000)
    await market.stock("NEW", sessions=19)
    await market.stock("SHORT", sessions=60)
    await market.stock("OLDQ")
    await market.stock("SPLIT", close=40.0)
    await market.stock("UNREAD")
    await market.universe()
    market.schwab.market = {
        "QUIET": quoted(volume=20_000),
        "STILL": quoted(),
        "MOVED": quoted(22.5),
        "SMALL": quoted(20.6),
        "PRICEONLY": quoted(30.0, volume=1_000),
        "WARR": quoted(),
        "FUND": quoted(),
        "CHEAP": quoted(0.55, volume=10_000_000),
        "THIN": quoted(),
        "NEW": quoted(),
        "SHORT": quoted(30.0),
        "OLDQ": quoted(age=timedelta(minutes=31)),
        "SPLIT": quoted(),
    }
    await market.poll()

    await market.job().run()

    candidates = await market.candidates()
    assert sorted(symbol for symbol, _ in candidates) == ["MOVED", "SHORT", "SMALL", "STILL"]
    assert {row.verdict for row in candidates.values()} == {Verdict.WITHHELD}
    assert {(row.trigger, row.rule_version, row.alert_id) for row in candidates.values()} == {
        (VOLUME_SURGE, "1", None)
    }
    still, moved, short = (candidates[symbol, TEN] for symbol in ("STILL", "MOVED", "SHORT"))
    assert still.inputs["fired"] == ["unusual_volume"]
    assert moved.inputs["fired"] == ["unusual_volume", "price_move"]
    assert moved.raw_score == still.raw_score > 0
    assert still.inputs == still.inputs | {
        "price": 20.0,
        "volume": HEAVY,
        "previous_close": 20.0,
        "normal_volume": 100_000.0,
        "volume_multiple": pytest.approx(5.2),
        "normal_dollar_volume": pytest.approx(2_000_000.0),
        "min_price": 1.0,
        "min_dollar_volume": 1_000_000.0,
        "change": 0.0,
        "benchmark_change": 0.0,
        "price_missing": None,
    }
    assert moved.inputs["typical_move"] == pytest.approx(1.4826 * 0.0196, abs=1e-4)
    assert moved.inputs["move_multiple"] == pytest.approx(0.125 / moved.inputs["typical_move"])
    # +3% is about one typical move.
    assert candidates["SMALL", TEN].inputs["fired"] == ["unusual_volume"]
    # Sixty sessions are enough for a normal and too few for a typical move.
    assert short.inputs["fired"] == ["unusual_volume"]
    assert short.inputs["price_missing"] == "no_typical_move"
    async with market.session_factory() as session:
        assert (await session.scalars(select(AlertRow))).all() == []
        # Nothing of it counts against the budget or an Alert's day.
        assert await CandidateRepository(session).list_announced(MONDAY) == []


async def test_without_a_reading_of_spy_volume_still_fires(market):
    await market.stock("MOVED")
    await market.universe()
    market.schwab.market = {"MOVED": quoted(30.0), "SPY": quoted(0.0)}  # unusable
    await market.poll()

    await market.job().run()

    found = (await market.candidates())["MOVED", TEN]
    assert found.inputs["fired"] == ["unusual_volume"]
    assert found.inputs["price_missing"] == "no_benchmark_reading"


async def test_judging_starts_30_minutes_after_the_open_and_the_start_is_a_setting(market):
    await market.stock("STILL")
    await market.universe()
    market.schwab.market = {"STILL": quoted()}
    early = eastern(MONDAY, 9, 45)
    await market.poll(early)

    await market.job().run()
    assert await market.candidates() == {}

    await market.job(settings=VolumeSurgeSettings(start=timedelta(minutes=15))).run()
    assert list(await market.candidates()) == [("STILL", early)]


async def test_a_half_day_counts_the_share_of_its_own_session(market):
    await market.stock("STILL", before=HALF_DAY)
    await market.universe(date(2026, 11, 25))
    market.schwab.market = {"STILL": quoted(volume=60_000)}
    await market.poll(eastern(HALF_DAY, 10, 0))

    await market.job().run()

    (found,) = (await market.candidates()).values()
    assert found.inputs["share_traded"] == pytest.approx(30 / 210)


async def test_the_floors_are_settings(market):
    await market.stock("THIN", volume=10_000)
    await market.universe()
    market.schwab.market = {"THIN": quoted()}
    await market.poll()

    await market.job(settings=VolumeSurgeSettings(floors=Floors(1.0, 100_000.0))).run()

    assert (await market.candidates())["THIN", TEN].inputs["min_dollar_volume"] == 100_000.0


async def test_each_poll_is_judged_once_and_a_restart_stores_nothing_twice(market):
    await market.stock("STILL")
    await market.universe()
    market.schwab.market = {"STILL": quoted()}
    job = market.job()
    await market.poll()
    await job.run()
    await job.run()
    later = TEN + timedelta(minutes=15)
    market.schwab.market = {"STILL": quoted(volume=2 * HEAVY)}
    await market.poll(later)
    await job.run()
    await market.job().run()  # a restart judges the session again

    assert sorted(await market.candidates()) == [("STILL", TEN), ("STILL", later)]


async def test_too_little_history_stores_hits_unranked_and_tells_ops_once(market, notices):
    await market.stock("STILL")
    await market.universe()
    await market.history("STILL", days=3)
    market.schwab.market = {"STILL": quoted()}
    job = market.job()

    await market.poll()
    await job.run()
    await market.poll(TEN + timedelta(minutes=15))
    await job.run()

    found = (await market.candidates())["STILL", TEN]
    assert found.strength is None and found.raw_score > 0
    assert notices == [
        "Volume surge ranking is failing (3 day(s) of Volume surge to rank against, need at least 7). "
        "See the ingest logs."
    ]


async def test_a_hit_is_ranked_against_the_replay_of_the_days_before(market, notices):
    await market.stock("STILL")
    await market.universe()
    await market.history("STILL")
    market.schwab.market = {"STILL": quoted(volume=44_500)}
    await market.poll()

    await market.job().run()

    # The history holds 40,000 to 49,000: five of the ten are no stronger.
    assert (await market.candidates())["STILL", TEN].strength == 0.5
    assert notices == []


async def test_a_replay_over_the_stored_readings_makes_the_hits_the_poll_did(market):
    await market.stock("STILL")
    await market.stock("MOVED")
    await market.stock("FILLED")
    await market.universe()
    job = market.job()
    later = TEN + timedelta(minutes=15)
    for mark, price in ((TEN, 22.5), (later, 20.1)):
        market.schwab.market = {"STILL": quoted(), "MOVED": quoted(price)}
        await market.poll(mark)
        await job.run()
    # A reading filled in afterwards: the replay judges it, the live job never does.
    async with market.session_factory() as session:
        await IntradayRepository(session).insert_readings([backfilled("FILLED", TEN, 20.0, HEAVY)])
        await session.commit()
    await market.job().run()

    detector = VolumeDetector(market.session_factory, CALENDAR, VolumeSurgeSettings(), EVEN_CURVE)
    replayed = await detector.hits(MONDAY, detector.marks(MONDAY))

    stored = await market.candidates()
    assert sorted(stored) == [("MOVED", TEN), ("MOVED", later), ("STILL", TEN), ("STILL", later)]
    assert sorted((hit.ticker, hit.polled_at) for hit in replayed) == sorted([*stored, ("FILLED", TEN)])
    for hit in replayed:
        if hit.ticker != "FILLED":
            row = stored[hit.ticker, hit.polled_at]
            assert row.inputs == {"fired": list(hit.fired), **hit.inputs.model_dump(mode="json")}
            assert row.raw_score == hit.score


@pytest.mark.parametrize(
    ("scale", "strength", "failing"),
    [
        # 20,000 to 29,000 shares of five-minute bars stand for 40,000 to 58,000, three of
        # them no more than the live 44,500.
        (2.0, 0.3, False),
        # With no factor no past day has a hit to rank against.
        (None, None, True),
    ],
)
async def test_live_and_backfilled_readings_are_ranked_together_by_the_scaled_volume(
    market, notices, scale, strength, failing
):
    await market.stock("STILL")
    await market.universe()
    # The first days' 20,000 to 22,000 are under the 23,077 that hits, unless they are scaled.
    await market.history("STILL", volume=20_000, scale=scale)
    market.schwab.market = {"STILL": quoted(volume=44_500)}
    await market.poll()

    await market.job().run()

    assert (await market.candidates())["STILL", TEN].strength == strength
    assert bool(notices) is failing


async def test_days_that_could_not_be_scaled_are_not_days_without_hits(market, notices):
    await market.stock("STILL")
    await market.universe()
    # Ten days with readings, but none of a day that could be scaled: nothing to rank against.
    await market.history("STILL", scale=None, market_scale=None)
    market.schwab.market = {"STILL": quoted(volume=44_500)}
    await market.poll()

    await market.job().run()

    assert (await market.candidates())["STILL", TEN].strength is None
    assert notices == [
        "Volume surge ranking is failing (0 day(s) of Volume surge to rank against, need at least 7). "
        "See the ingest logs."
    ]


async def test_a_backfilled_reading_is_judged_by_its_scaled_volume_or_not_at_all(market):
    await market.stock("SCALED")
    await market.stock("UNSCALED")
    await market.stock("SHRUNK")
    await market.universe()
    async with market.session_factory() as session:
        await IntradayRepository(session).insert_readings(
            [
                backfilled("SCALED", TEN, 20.0, 12_000, scale=2.0),
                # Far over the threshold as it is, but nothing says what it stands for.
                backfilled("UNSCALED", TEN, 20.0, HEAVY, scale=None),
                backfilled("SHRUNK", TEN, 20.0, HEAVY, scale=0.5),
            ]
        )
        await session.commit()

    detector = VolumeDetector(market.session_factory, CALENDAR, VolumeSurgeSettings(), EVEN_CURVE)
    (hit,) = await detector.hits(MONDAY, detector.marks(MONDAY))

    assert (hit.ticker, hit.inputs.volume) == ("SCALED", 24_000)
    assert hit.inputs.volume_multiple == pytest.approx(24_000 / (100_000 * 30 / 390))


async def test_a_hit_on_a_stock_under_a_million_dollars_is_still_judged_on_the_shared_curve(market):
    # $400,000 a day, under the size group and over a floor lowered to take it.
    await market.stock("SMALL", volume=20_000)
    await market.universe()
    market.schwab.market = {"SMALL": quoted()}
    await market.poll()

    await market.job(curve=VOLUME_CURVE, settings=VolumeSurgeSettings(floors=Floors(min_dollar_volume=1.0))).run()

    inputs = (await market.candidates())["SMALL", TEN].inputs
    elapsed = 30 / 390
    assert inputs["share_traded"] == share_traded(VOLUME_CURVE, elapsed)
    assert inputs["share_traded"] != share_traded(SMALL_STOCK_VOLUME_CURVE, elapsed)


async def test_an_unpolled_mark_is_not_judged(market):
    await market.stock("STILL")
    await market.universe()
    async with market.session_factory() as session:
        await IntradayRepository(session).insert_readings([backfilled("STILL", TEN, 20.0, HEAVY)])
        await IntradayRepository(session).record_poll(
            IntradayPoll(polled_at=TEN, asked=1, read=1, failed=0, completed_at=TEN)
        )
        await session.commit()

    await market.job().run()

    # The mark is polled, but its only reading is backfilled; the next mark was never polled.
    assert await market.candidates() == {}


async def test_without_a_volume_curve_nothing_is_judged_and_it_is_said_once(market, notices, caplog):
    await market.stock("STILL")
    await market.universe()
    market.schwab.market = {"STILL": quoted()}
    await market.poll()
    job = market.job(curve=())

    with caplog.at_level(logging.WARNING, logger="rs_ingest.volume_surge"):
        await job.run()
        await job.run()

    assert await market.candidates() == {}
    assert notices == []
    said = [record.message for record in caplog.records if record.name == "rs_ingest.volume_surge"]
    assert said == [
        "volume surge: no volume curve is stored yet, so no reading is judged"
    ]


async def _ready(market, *symbols: str) -> None:
    """`symbols` listed, and ten days of history: a hit of 40,000 shares or more clears the bar."""
    for symbol in symbols:
        await market.stock(symbol)
    await market.universe()
    await market.history(symbols[0])


async def test_with_posting_on_a_strong_hit_is_an_alert_on_the_reading_that_fired(market):
    await _ready(market, "STILL", "WEAK")
    await market.choose(VOLUME_SURGE, PostingChoice.ON)
    market.schwab.market = {"STILL": quoted(20.08, 44_500), "WEAK": quoted(volume=30_000)}
    await market.poll()

    await market.job().run()

    (alert,) = await market.alerts()
    assert (alert.symbol, alert.trigger, alert.rule_version, alert.triggered_at) == ("STILL", VOLUME_SURGE, "1", TEN)
    # The reading's price and quote time, not a quote of the writing.
    assert (alert.alert_price, alert.quote_time) == (20.08, TEN + timedelta(seconds=25))
    payload = VolumeSurgePayload.model_validate(alert.payload)
    figures = payload.figures
    assert (figures.polled_at, figures.fired, figures.price, figures.volume) == (
        TEN, ("unusual_volume",), 20.08, 44_500
    )
    assert figures.volume_multiple == pytest.approx(44_500 / (100_000 * 30 / 390))
    assert figures.change == pytest.approx(0.004)
    assert payload.next_earnings.date == date(2027, 2, 4)
    candidates = await market.candidates()
    assert candidates["STILL", TEN].verdict == Verdict.POSTED
    assert candidates["STILL", TEN].alert_id == alert.id
    assert candidates["WEAK", TEN].verdict == Verdict.BELOW_BAR


async def test_with_price_moves_only_a_stock_posts_later_on_a_price_move(market):
    await _ready(market, "STILL")
    await market.choose(VOLUME_SURGE, PostingChoice.PRICE_MOVES)
    job = market.job()
    market.schwab.market = {"STILL": quoted()}
    await market.poll()
    await job.run()
    assert await market.alerts() == []

    later = TEN + timedelta(minutes=15)
    market.schwab.market = {"STILL": quoted(22.5, 2 * HEAVY)}
    await market.poll(later)
    await job.run()

    (alert,) = await market.alerts()
    assert VolumeSurgePayload.model_validate(alert.payload).figures.fired == ("unusual_volume", "price_move")
    candidates = await market.candidates()
    assert [candidates["STILL", at].verdict for at in (TEN, later)] == [Verdict.WITHHELD, Verdict.POSTED]


async def test_on_a_popularity_alert_a_volume_hit_replies_only_when_it_clears_its_own_bar(market):
    await _ready(market, "STILL", "WEAK")
    await market.choose(VOLUME_SURGE, PostingChoice.ON)
    market.clock.current = TEN + timedelta(seconds=10)
    await market.popularity("STILL", "WEAK").run()
    market.schwab.market = {"STILL": quoted(volume=44_500), "WEAK": quoted(volume=30_000)}
    await market.poll()

    await market.job().run()

    # The poll writes its two Alerts at once, so their order is not fixed.
    alerts = {(a.symbol, a.trigger): a for a in await market.alerts()}
    assert sorted(alerts) == [("STILL", POPULARITY_SURGE), ("STILL", VOLUME_SURGE), ("WEAK", POPULARITY_SURGE)]
    answered = alerts["STILL", VOLUME_SURGE]
    assert answered.reply_to == alerts["STILL", POPULARITY_SURGE].id
    reply = EscalationPayload.model_validate(answered.payload)
    assert reply.first_of_trigger and reply.new_rules == ("unusual_volume",)
    assert (reply.strength_before, reply.strength_after) == (None, None)
    assert reply.figures.trigger == VOLUME_SURGE and reply.figures.volume == 44_500
    async with market.session_factory() as session:
        verdicts = await session.execute(
            select(CandidateRow.symbol, CandidateRow.verdict).where(CandidateRow.trigger == VOLUME_SURGE)
        )
        assert sorted(verdicts.all()) == [("STILL", Verdict.REPLY), ("WEAK", Verdict.BELOW_BAR)]


async def test_on_a_volume_alert_a_popularity_hit_replies_with_why(market):
    await _ready(market, "STILL")
    await market.choose(VOLUME_SURGE, PostingChoice.ON)
    market.schwab.market = {"STILL": quoted(volume=44_500)}
    await market.poll()
    await market.job().run()

    market.clock.current = TEN + timedelta(minutes=1)
    await market.popularity("STILL").run()

    alert, reply = await market.alerts()
    assert (alert.trigger, reply.trigger, reply.reply_to) == (VOLUME_SURGE, POPULARITY_SURGE, alert.id)
    payload = EscalationPayload.model_validate(reply.payload)
    assert payload.first_of_trigger and payload.new_rules == ("mention_surge",)
    assert (payload.figures.mentions, payload.figures.mentions_24h_ago) == (90, 20)


async def test_two_triggers_deciding_at_once_stay_inside_the_shared_budget(market):
    heavy = [f"VOL{i}" for i in range(5)]
    await _ready(market, *heavy)
    await market.choose(VOLUME_SURGE, PostingChoice.ON)
    market.schwab.market = {symbol: quoted(volume=44_500) for symbol in heavy}
    await market.poll()
    popular = market.popularity(*(f"POP{i}" for i in range(5)))

    await asyncio.gather(popular.run(), market.job().run())

    posted = [alert.trigger for alert in await market.alerts()]
    assert len(posted) == 6
    assert max(posted.count(POPULARITY_SURGE), posted.count(VOLUME_SURGE)) <= 4


# Six stocks, one more than any Trigger may post in a day.
SIX = tuple(f"VOL{i}" for i in range(6))


async def _heavy(market, at: datetime = TEN, *symbols: str) -> None:
    market.schwab.market = {symbol: quoted(volume=44_500) for symbol in symbols or SIX}
    await market.poll(at)


@pytest.mark.parametrize("trigger", [POPULARITY_SURGE, VOLUME_SURGE])
async def test_a_trigger_posting_alone_has_a_budget_of_five(market, trigger):
    await _ready(market, *SIX)
    await market.choose(POPULARITY_SURGE, PostingChoice.OFF)
    await market.choose(trigger, PostingChoice.ON)

    if trigger == VOLUME_SURGE:
        await _heavy(market)
        await market.job().run()
    else:
        await market.popularity(*SIX).run()

    assert [alert.trigger for alert in await market.alerts()] == [trigger] * 5
    async with market.session_factory() as session:
        verdicts = await session.scalars(select(CandidateRow.verdict).where(CandidateRow.trigger == trigger))
        assert sorted(verdicts) == [Verdict.OVER_BUDGET] + [Verdict.POSTED] * 5


async def test_while_two_triggers_post_either_takes_at_most_four(market):
    await _ready(market, "STILL")
    await market.choose(VOLUME_SURGE, PostingChoice.PRICE_MOVES)

    await market.popularity(*SIX).run()

    assert len(await market.alerts()) == 4


@pytest.mark.parametrize(("others", "bar_target"), [(PostingChoice.OFF, 5), (PostingChoice.ON, 3)])
async def test_the_bar_follows_how_many_triggers_post(market, others, bar_target):
    await market.choose(VOLUME_SURGE, others)
    reddit = Reddit(["STILL"])

    await market.popularity(reddit=reddit).run()

    assert reddit.bar_targets == [bar_target]


async def test_popularity_turned_off_is_withheld_and_still_recorded(market):
    await market.choose(POPULARITY_SURGE, PostingChoice.OFF)

    await market.popularity("STILL").run()

    assert await market.alerts() == []
    async with market.session_factory() as session:
        assert list(await session.scalars(select(CandidateRow.verdict))) == [Verdict.WITHHELD]


async def test_a_change_between_two_runs_takes_effect_at_the_second(market):
    await _ready(market, "FIRST", "SECOND", "THIRD")
    job = market.job()
    later, last = TEN + timedelta(minutes=15), TEN + timedelta(minutes=30)
    # Every stock is quoted at each poll; only the one named trades heavily.
    quiet = {symbol: quoted(volume=1_000) for symbol in ("FIRST", "SECOND", "THIRD")}

    async def poll(at: datetime, symbol: str) -> None:
        market.schwab.market = quiet | {symbol: quoted(volume=2 * HEAVY)}
        await market.poll(at)

    await poll(TEN, "FIRST")
    await job.run()

    await market.choose(VOLUME_SURGE, PostingChoice.ON)
    await poll(later, "SECOND")
    await job.run()

    await market.choose(VOLUME_SURGE, PostingChoice.OFF)
    await poll(last, "THIRD")
    await job.run()

    candidates = await market.candidates()
    assert [candidates[key].verdict for key in (("FIRST", TEN), ("SECOND", later), ("THIRD", last))] == [
        Verdict.WITHHELD, Verdict.POSTED, Verdict.WITHHELD,
    ]


def _unreadable(monkeypatch) -> None:
    async def refuse(self):
        raise RuntimeError("the choices cannot be read")

    monkeypatch.setattr(TriggerPostingRepository, "choices", refuse)


async def test_a_run_that_cannot_read_the_choices_fails_and_the_next_judges_its_poll(market, monkeypatch):
    await _ready(market, "STILL")
    await market.choose(VOLUME_SURGE, PostingChoice.ON)
    await _heavy(market, TEN, "STILL")
    job = market.job()
    with monkeypatch.context() as broken:
        _unreadable(broken)
        with pytest.raises(RuntimeError, match="cannot be read"):
            await job.run()
    assert await market.candidates() == {}

    await job.run()

    assert [alert.symbol for alert in await market.alerts()] == ["STILL"]


async def test_a_popularity_poll_that_cannot_read_the_choices_is_judged_by_the_next(market, monkeypatch):
    poll = market.popularity("STILL")
    with monkeypatch.context() as broken:
        _unreadable(broken)
        with pytest.raises(RuntimeError, match="cannot be read"):
            await poll.run()
    assert await market.alerts() == []

    market.clock.current = TEN + timedelta(minutes=30)
    await poll.run()

    first = (await market.alerts())[0]
    assert (first.symbol, first.triggered_at) == ("STILL", TEN)
