"""Virtual time and a synthetic market for the volume probe's tests.

Every stock trades the same shape of day, scaled: 10 shares in each five-minute pre-market
bar, 100 in each regular one, 1,000 at once at the close and 1 in each bar after it. Its
daily bar is everything up to and including the close, its quote volume everything so far.
"""

import json
from collections.abc import Callable, Iterator
from dataclasses import dataclass
from datetime import UTC, date, datetime, time, timedelta
from pathlib import Path
from typing import Any

import pytest

from rs_domain import EASTERN, eastern_day
from rs_ingest.rate_limit import RateLimiter
from rs_ingest.tools.volume_probe.runner import VolumeProbeRunner
from rs_ingest.tools.volume_probe.store import Plan, VolumeProbeDir
from rs_sources import ExchangeCalendar

CALENDAR = ExchangeCalendar()
# A Wednesday (EDT), and the half day after Thanksgiving a year before it.
SESSION = date(2026, 10, 28)
HALF_DAY = date(2025, 11, 28)
PRICE = 10.0
# Shares in each pre-market bar of the day's shape, for a scale that trades another one.
PRE_MARKET: dict[int, int] = {}
BAR = timedelta(minutes=5)
# Times the day's shape, which at PRICE puts a stock in each size group.
SCALES = {"TINY": 1, "SMALL": 20, "MID.A": 200, "BIG": 2000, "SPY": 2000}


def at(hour: int, minute: int = 0, day: date = SESSION) -> datetime:
    return datetime.combine(day, time(hour, minute), tzinfo=EASTERN).astimezone(UTC)


def day_bars(day: date, scale: int) -> list[tuple[datetime, int]]:
    """(bar start, volume) from 07:00 to 20:00 ET; the close's print is its own bar."""
    opens, closes = CALENDAR.session_open(day), CALENDAR.session_close(day)
    start, end = at(7, day=day), at(20, day=day)
    bars = []
    while start < end:
        volume = PRE_MARKET.get(scale, 10) if start < opens else 100 if start < closes else 1000 if start == closes else 1
        bars.append((start, volume * scale))
        start += BAR
    return bars


def traded(day: date, scale: int, now: datetime) -> list[tuple[datetime, int]]:
    """The bars there are at `now`: the running one holds its share so far, the close's print
    all of it at once."""
    closes = CALENDAR.session_close(day)
    found = []
    for start, volume in day_bars(day, scale):
        if start > now or (start == now and start != closes):
            break
        part = 1.0 if start == closes else min((now - start) / BAR, 1.0)
        found.append((start, round(volume * part)))
    return found


class FakeClock:
    def __init__(self, start: datetime) -> None:
        self._now = start

    def now(self) -> datetime:
        return self._now

    def timestamp(self) -> float:
        return self._now.timestamp()

    async def sleep(self, seconds: float) -> None:
        self._now += timedelta(seconds=seconds)


class Response:
    def __init__(self, status_code: int, payload: object) -> None:
        self.status_code = status_code
        self.content = json.dumps(payload).encode()


def candle(start: datetime, volume: int) -> dict[str, Any]:
    return {"datetime": int(start.timestamp() * 1000), "close": PRICE, "volume": volume}


@dataclass
class Call:
    kind: str  # "quotes", "daily" or "five"
    symbol: str
    at: datetime
    end: datetime | None = None


class ProcessDied(BaseException):
    """Not an Exception, so nothing in the probe can swallow it: the process is gone."""


class FakeSchwab:
    """The slice of schwab-py's async client the probe uses."""

    def __init__(self, clock: FakeClock) -> None:
        self._clock = clock
        self.calls: list[Call] = []
        self.quote_limit = 200
        self.history_days = (HALF_DAY, date(2026, 10, 26), date(2026, 10, 27), SESSION)
        self.daily_bar_from = timedelta(hours=1)  # after its session's close
        self.fail: Callable[[Call], Response | None] = lambda call: None
        self.die_on_call: int | None = None

    def _record(self, call: Call) -> Response | None:
        self.calls.append(call)
        if self.die_on_call == len(self.calls):
            raise ProcessDied
        return self.fail(call)

    @staticmethod
    def _scale(spelled: str) -> int:
        return SCALES.get(spelled.replace("/", "."), 1)

    async def get_quote(self, symbol: str) -> Response:
        return Response(200, {symbol: {}})

    async def get_quotes(self, symbols: list[str]) -> Response:
        now = self._clock.now()
        if failure := self._record(Call("quotes", ",".join(symbols), now)):
            return failure
        if len(symbols) > self.quote_limit:
            return Response(400, {})
        day = eastern_day(now)
        payload = {
            symbol: {"quote": {"totalVolume": sum(v for _, v in traded(day, self._scale(symbol), now))}}
            for symbol in symbols
        }
        return Response(200, payload)

    async def get_price_history_every_day(
        self, symbol: str, *, start_datetime: datetime, end_datetime: datetime, need_extended_hours_data: bool
    ) -> Response:
        assert need_extended_hours_data is False and start_datetime.tzinfo and end_datetime.tzinfo
        now = self._clock.now()
        if failure := self._record(Call("daily", symbol, now)):
            return failure
        first = max(start_datetime.astimezone(EASTERN).date(), date(2026, 9, 1))
        days = [HALF_DAY, *CALENDAR.sessions_in_range(first, end_datetime.astimezone(EASTERN).date())]
        candles = []
        for day in days:
            if now < CALENDAR.session_close(day) + self.daily_bar_from:
                continue
            total = sum(v for start, v in day_bars(day, self._scale(symbol)) if start <= CALENDAR.session_close(day))
            candles.append(candle(at(0, day=day), total))
        return Response(200, {"candles": candles, "empty": not candles})

    async def get_price_history_every_five_minutes(
        self, symbol: str, *, start_datetime: datetime, end_datetime: datetime, need_extended_hours_data: bool
    ) -> Response:
        assert need_extended_hours_data is True
        now = self._clock.now()
        if failure := self._record(Call("five", symbol, now, end_datetime)):
            return failure
        candles = [
            candle(start, volume)
            for day in self.history_days
            if start_datetime.astimezone(EASTERN).date() <= day <= end_datetime.astimezone(EASTERN).date()
            for start, volume in traded(day, self._scale(symbol), now)
        ]
        return Response(200, {"candles": candles, "empty": not candles})


class Harness:
    ProcessDied = ProcessDied

    def __init__(self, tmp_path: Path) -> None:
        self.clock = FakeClock(at(10))
        self.schwab = FakeSchwab(self.clock)
        self.directory = tmp_path / "probe"
        self.client_error: Exception | None = None

    @property
    def out(self) -> VolumeProbeDir:
        return VolumeProbeDir(self.directory)

    async def _make_client(self) -> FakeSchwab:
        if self.client_error is not None:
            raise self.client_error
        return self.schwab

    async def run(self) -> None:
        """One run of the command over the output directory: the stored plan, else a new one."""
        out = self.out
        plan = out.load_plan()
        if plan is None:
            plan = self.plan()
            out.save_plan(plan)
        await VolumeProbeRunner(
            plan=plan,
            out=out,
            make_client=self._make_client,
            calendar=CALENDAR,
            limiter=RateLimiter(20, now=self.clock.timestamp, sleep=self.clock.sleep),
            clock=self.clock,
            sleep=self.clock.sleep,
            timer=self.clock.timestamp,
        ).run()

    @staticmethod
    def plan() -> Plan:
        return Plan(
            seed=1,
            session_day=SESSION,
            listings=260,
            company_shares=250,
            pool=("TINY", "SMALL", "MID.A", "BIG"),
            batch_symbols=tuple(f"S{n:03d}" for n in range(250)),
            per_group=2,
            compare_per_group=1,
        )


@pytest.fixture
def harness(tmp_path: Path) -> Harness:
    """The command started at 10:00 ET on the session it compares."""
    return Harness(tmp_path)


@pytest.fixture(name="at")
def at_fixture() -> Any:
    """`at(hour, minute)` in ET on the session, and `at.parse` for a recorded time."""

    def make(hour: int, minute: int = 0) -> datetime:
        return at(hour, minute)

    make.parse = datetime.fromisoformat  # type: ignore[attr-defined]
    return make


@pytest.fixture
def pre_market() -> Iterator[dict[int, int]]:
    yield PRE_MARKET
    PRE_MARKET.clear()


@pytest.fixture
def response() -> type[Response]:
    return Response
