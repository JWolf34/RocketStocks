"""Runs the probe: the next call is decided from the plan, the records and the clock, so a
restart carries on where the records stop.

In order of priority:

1. Live comparisons of the compared stocks: every half hour of the session one quote call
   for all of them, then (a few minutes later, so the bars cover that moment) each one's
   five-minute bars of the day; a quote call just after the close, and one once extended
   hours are over.
2. The survey: how many symbols a quote call takes, the daily history that sizes the drawn
   company shares, the five-minute history of the sample, and an older window of a few of them.
3. Early the next morning, when the day's bars are whole and before ingest's morning pass:
   each compared stock's daily bar and five-minute bars of the session.

A call with no answer or a 5xx is made once more. A dead or missing token stops the run, and
so does a long row of failures; the same command picks it up again.
"""

import logging
import time
from collections.abc import Awaitable, Callable
from dataclasses import dataclass, replace
from datetime import date, datetime, timedelta
from typing import Any, Protocol

import httpx
from sqlalchemy.exc import SQLAlchemyError

from rs_domain import EASTERN, Clock, TradingCalendar, eastern_day, eastern_day_start
from rs_ingest.chains import ATTEMPTS
from rs_ingest.tools.sweep_probe.payloads import parse_json_object
from rs_ingest.tools.sweep_probe.store import error_text, slug
from rs_ingest.tools.volume_probe.payloads import (
    answered_symbols,
    by_day,
    daily_candles,
    normal_dollar_volume,
)
from rs_ingest.tools.volume_probe.store import (
    BENCHMARK,
    SIZE_GROUPS,
    Plan,
    Record,
    VolumeProbeDir,
)
from rs_sources.schwab import (
    SchwabAuthError,
    TokenMissingError,
    five_minute_candles,
    schwab_symbol,
    translate_auth_errors,
)

logger = logging.getLogger(__name__)

# Symbols per quote call tried, smallest first, until one is refused or cut short.
BATCH_SIZES = (100, 200, 300, 500, 750, 1000, 1500, 2000)
# A quote answer accounting for fewer of its symbols than this was cut short.
CUT_SHORT_BELOW = 0.95
HISTORY_DAYS = 400  # more than five-minute history is known to reach
ROUND_EVERY = timedelta(minutes=30)
FIRST_ROUND_AFTER_OPEN = timedelta(minutes=15)
LAST_ROUND_BEFORE_CLOSE = timedelta(minutes=10)
BARS_AFTER_QUOTE = timedelta(minutes=6)
CLOSE_QUOTE_AFTER = timedelta(minutes=1)
CLOSE_QUOTE_WITHIN = timedelta(minutes=10)
# Eastern times. Extended hours end at 20:00; ingest's evening sweep is running then, so only
# the one quote call is made. The bars wait for the gap before its morning pass at 07:00.
EVENING_QUOTE_AT = timedelta(hours=20, minutes=5)  # on the session's day
AFTER_BARS_AT = timedelta(days=1, hours=4, minutes=5)  # from the session's day
# A daily bar that is not there yet is asked for again this often, until this time.
DAILY_RETRY = timedelta(minutes=30)
DAILY_GIVE_UP_AT = timedelta(days=1, hours=6, minutes=30)
NO_SESSION_BAR = "no daily bar for the session yet"
# A client is reused this long; a token ingest refreshed or a re-login is then picked up.
CLIENT_MAX_AGE = timedelta(minutes=5)
MAX_FAILURES_IN_A_ROW = 10
WAIT_CHUNK_SECONDS = 60.0


class ProbeStopped(RuntimeError):
    """The run cannot go on; the message says why."""


class Limiter(Protocol):
    async def acquire(self) -> None: ...


@dataclass(frozen=True)
class Step:
    key: str
    request: Callable[[Any], Awaitable[Any]]
    symbol: str | None = None
    asked: int | None = None  # symbols in a quote call
    session: date | None = None  # a session the answer must hold a candle of
    ladder: bool = False  # a try at how many symbols a quote call takes


def _quotes(key: str, symbols: tuple[str, ...], *, ladder: bool = False) -> Step:
    spelled = [schwab_symbol(symbol) for symbol in symbols]

    async def request(client: Any) -> Any:
        return await client.get_quotes(spelled)

    return Step(key, request, asked=len(spelled), ladder=ladder)


def _daily(key: str, symbol: str, start: datetime, end: datetime, session: date | None = None) -> Step:
    async def request(client: Any) -> Any:
        return await client.get_price_history_every_day(
            schwab_symbol(symbol), start_datetime=start, end_datetime=end, need_extended_hours_data=False
        )

    return Step(key, request, symbol=symbol, session=session)


def _five_minute(key: str, symbol: str, start: datetime, end: datetime) -> Step:
    async def request(client: Any) -> Any:
        return await client.get_price_history_every_five_minutes(
            schwab_symbol(symbol), start_datetime=start, end_datetime=end, need_extended_hours_data=True
        )

    return Step(key, request, symbol=symbol)


def _end_of(day: date) -> datetime:
    return eastern_day_start(day + timedelta(days=1)) - timedelta(seconds=1)


def _eastern(day: date, since_midnight: timedelta) -> datetime:
    """The Eastern wall-clock time `since_midnight` of `day` (days carry into later dates)."""
    return datetime.combine(day, datetime.min.time(), tzinfo=EASTERN) + since_midnight


class VolumeProbeRunner:
    def __init__(
        self,
        *,
        plan: Plan,
        out: VolumeProbeDir,
        make_client: Callable[[], Awaitable[Any]],
        calendar: TradingCalendar,
        limiter: Limiter,
        clock: Clock,
        sleep: Callable[[float], Awaitable[None]],
        timer: Callable[[], float] = time.perf_counter,
    ) -> None:
        self._plan = plan
        self._out = out
        self._make_client = make_client
        self._limiter = limiter
        self._clock = clock
        self._sleep = sleep
        self._timer = timer
        self._open = calendar.session_open(plan.session_day)
        self._close = calendar.session_close(plan.session_day)
        self._evening_quote_at = _eastern(plan.session_day, EVENING_QUOTE_AT)
        self._after_bars_at = _eastern(plan.session_day, AFTER_BARS_AT)
        self._daily_give_up_at = _eastern(plan.session_day, DAILY_GIVE_UP_AT)
        self._client: Any | None = None
        self._client_built: datetime | None = None
        self._tried: set[str] = set()  # asked by this run; a failure is left to the next one
        self._failures = 0

    async def run(self) -> None:
        logger.info("probe starting", extra={"session": self._plan.session_day.isoformat()})
        while True:
            step = self._live_step() or self._survey_step() or self._after_step()
            if step is not None:
                await self._call(step)
                continue
            until = self._next_due()
            if until is None:
                break
            await self._sleep(min(max((until - self._clock.now()).total_seconds(), 1.0), WAIT_CHUNK_SECONDS))
        if not self._out.rounds(self._plan):
            logger.warning(
                "no live comparison was taken: run the same command again and it compares the next session"
            )
        logger.info("probe complete", extra={"records": len(self._out.records)})

    def _done(self, key: str) -> bool:
        return key in self._tried or self._out.terminal(key) is not None

    # ---- live comparisons

    def _live_step(self) -> Step | None:
        if self._plan.sample is None:
            return None
        now = self._clock.now()
        rounds = self._out.rounds(self._plan)
        if self._open + FIRST_ROUND_AFTER_OPEN <= now <= self._close - LAST_ROUND_BEFORE_CLOSE and (
            not rounds or now - datetime.fromisoformat(rounds[-1].at) >= ROUND_EVERY
        ):
            return _quotes(self._plan.key(f"round/{len(rounds) + 1:02d}/quote"), self._plan.compared)
        close_due = self._close + CLOSE_QUOTE_AFTER
        if close_due <= now <= close_due + CLOSE_QUOTE_WITHIN and not self._done(self._plan.key("close/quote")):
            return _quotes(self._plan.key("close/quote"), self._plan.compared)
        day = self._plan.session_day
        for number, quote in enumerate(rounds, start=1):
            if not quote.ok or now - datetime.fromisoformat(quote.at) < BARS_AFTER_QUOTE:
                continue
            for symbol in self._plan.compared:
                key = self._plan.key(f"round/{number:02d}/bars/{slug(symbol)}")
                if not self._done(key):
                    return _five_minute(key, symbol, eastern_day_start(day), _end_of(day))
        return None

    # ---- survey

    def _survey_step(self) -> Step | None:
        step = self._batch_step()
        if step is not None:
            return step
        now = self._clock.now()
        since = eastern_day_start(eastern_day(now) - timedelta(days=HISTORY_DAYS))
        if self._plan.sample is None:
            for symbol in self._plan.pool:
                if not self._done(key := f"daily/{slug(symbol)}"):
                    return _daily(key, symbol, since, now)
            self._choose_sample()
        for symbol in (BENCHMARK, *self._plan.sampled):
            if not self._done(key := f"history/{slug(symbol)}"):
                return _five_minute(key, symbol, since, now)
        for symbol in self._plan.checked:
            history = self._out.latest(f"history/{slug(symbol)}")
            if self._done(key := f"older/{slug(symbol)}") or history is None or not history.ok:
                continue
            found = five_minute_candles(self._out.payload(history))[0].bars
            if found:
                day_before = eastern_day(found[0].start) - timedelta(days=1)
                if _end_of(day_before) > since:
                    return _five_minute(key, symbol, since, _end_of(day_before))
        return None

    def _batch_step(self) -> Step | None:
        symbols = self._plan.batch_symbols
        for size in BATCH_SIZES:
            size = min(size, len(symbols))
            key = f"batch/{size}"
            if not self._done(key):
                return _quotes(key, symbols[:size], ladder=True)
            record = self._out.latest(key)
            if record is None or not record.ok or size == len(symbols):
                break
        return None

    def _choose_sample(self) -> None:
        sample: dict[str, list[str]] = {name: [] for name, _ in SIZE_GROUPS}
        for symbol in self._plan.pool:
            record = self._out.latest(f"daily/{slug(symbol)}")
            if record is None or not record.ok:
                continue
            dollars = normal_dollar_volume(self._out.payload(record), eastern_day(datetime.fromisoformat(record.at)))
            if not dollars:
                continue
            group = next(name for name, least in reversed(SIZE_GROUPS) if dollars >= least)
            if len(sample[group]) < self._plan.per_group:
                sample[group].append(symbol)
        if not any(sample.values()):
            raise ProbeStopped("no drawn stock has enough daily history to size; see records.jsonl, then run again")
        self._plan = self._plan.with_sample({group: tuple(symbols) for group, symbols in sample.items()})
        self._out.save_plan(self._plan)
        logger.info("sample drawn", extra={group: len(symbols) for group, symbols in sample.items()})

    # ---- after the session

    def _after_step(self) -> Step | None:
        now = self._clock.now()
        day = self._plan.session_day
        # Another day's quote says nothing about this session.
        key = self._plan.key("evening/quote")
        if now >= self._evening_quote_at and eastern_day(now) == day and not self._done(key):
            return _quotes(key, self._plan.compared)
        if now < self._after_bars_at:
            return None
        for symbol in self._plan.compared:
            if not self._done(key := self._plan.key(f"after/bars/{slug(symbol)}")):
                return _five_minute(key, symbol, eastern_day_start(day), _end_of(day))
            key = self._plan.key(f"after/daily/{slug(symbol)}")
            retry = self._daily_retry_at(key)
            if not self._done(key) or (retry is not None and now >= retry):
                return _daily(key, symbol, eastern_day_start(day - timedelta(days=7)), _end_of(day), session=day)
        return None

    def _daily_retry_at(self, key: str) -> datetime | None:
        record = self._out.latest(key)
        if record is None or record.detail != NO_SESSION_BAR:
            return None
        retry = datetime.fromisoformat(record.at) + DAILY_RETRY
        return retry if retry <= self._daily_give_up_at else None

    def _next_due(self) -> datetime | None:
        """When there will next be something to do; None when the run is complete."""
        now = self._clock.now()
        due = [self._close + CLOSE_QUOTE_AFTER, self._evening_quote_at, self._after_bars_at]
        rounds = self._out.rounds(self._plan)
        last = datetime.fromisoformat(rounds[-1].at) if rounds else None
        following = max(self._open + FIRST_ROUND_AFTER_OPEN, last + ROUND_EVERY if last else self._open)
        if following <= self._close - LAST_ROUND_BEFORE_CLOSE:
            due.append(following)
        if last:
            due.append(last + BARS_AFTER_QUOTE)
        due += [
            retry
            for symbol in self._plan.compared
            if (retry := self._daily_retry_at(self._plan.key(f"after/daily/{slug(symbol)}"))) is not None
        ]
        return min((moment for moment in due if moment > now), default=None)

    # ---- one call

    async def _current_client(self) -> Any:
        now = self._clock.now()
        if self._client is None or self._client_built is None or now - self._client_built > CLIENT_MAX_AGE:
            self._client = None
            self._client = await self._make_client()
            self._client_built = now
        return self._client

    async def _call(self, step: Step) -> None:
        for _ in range(ATTEMPTS):
            record = await self._attempt(step)
            if record.status is not None and record.status < 500:
                break
        self._out.append(record)
        self._tried.add(step.key)
        logger.info(
            "call",
            extra={
                "call_key": record.key,
                "status": record.status,
                "bytes": record.bytes,
                "latency_s": record.latency_s,
                "detail": record.detail,
            },
        )
        # A refused quote call is an answer of the ladder, not a sign that Schwab is unwell.
        answered = record.status in (200, 400, 404) or (record.status is not None and step.ladder)
        self._failures = 0 if answered else self._failures + 1
        if self._failures >= MAX_FAILURES_IN_A_ROW:
            raise ProbeStopped(
                f"{self._failures} calls in a row failed (last: {record.status or record.detail}); "
                "run the same command again once Schwab answers"
            )

    async def _attempt(self, step: Step) -> Record:
        def record(**more: Any) -> Record:
            return Record(step.key, at.isoformat(), symbol=step.symbol, asked=step.asked, **more)

        at = self._clock.now()
        try:
            client = await self._current_client()
            await self._limiter.acquire()
            at = self._clock.now()
            started = self._timer()
            with translate_auth_errors():
                response = await step.request(client)
        except (TokenMissingError, SchwabAuthError) as exc:
            raise ProbeStopped(f"no usable Schwab token ({exc}): sign in again, then run the same command") from None
        except (TimeoutError, httpx.HTTPError, SQLAlchemyError, OSError, ValueError) as exc:
            return record(detail=error_text(exc))

        latency = round(self._timer() - started, 3)
        status, content = response.status_code, response.content
        if status == 401:
            self._client = None  # the next call rebuilds from whatever the row holds by then
        raw = self._out.write_raw(step.key, content) if content else None
        found = record(status=status, bytes=len(content), latency_s=latency, raw=raw)
        if status != 200:
            return found
        return self._judge(step, found, content)

    def _judge(self, step: Step, record: Record, content: bytes) -> Record:
        """What a 200 answer is worth: all the symbols of a quote call, the session's daily bar."""
        payload = parse_json_object(content) or {}
        returned = None if step.asked is None else answered_symbols(payload)
        detail = None
        if not payload:
            detail = "200 body is not a JSON object"
        elif step.ladder and (returned or 0) < CUT_SHORT_BELOW * (step.asked or 0):
            detail = "answer cut short"
        elif step.session is not None and step.session not in by_day(daily_candles(payload)):
            detail = NO_SESSION_BAR
        return replace(record, returned=returned, detail=detail)


__all__ = ["BATCH_SIZES", "ProbeStopped", "VolumeProbeRunner"]
