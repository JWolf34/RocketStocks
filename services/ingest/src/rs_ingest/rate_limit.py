"""The shared Schwab call budget: one limiter in `Dependencies`, awaited by
every job before each Schwab request, so concurrent jobs cannot together
exceed the account's rate limit. A second process (the intraday backfill)
shares that budget through the database: the daemon's limiter reserves its
slots there first, and the backfill's `BackgroundLimiter` takes only what the
daemon leaves."""

import asyncio
import logging
from collections.abc import Awaitable, Callable
from typing import Protocol

logger = logging.getLogger(__name__)

SECONDS_PER_MINUTE = 60.0
# A background caller stands back this long after the daemon's last call, so it does not slip
# between the calls of a running pass.
BACKGROUND_QUIET_SECONDS = 30.0


class SharedBudget(Protocol):
    """The slice of rs_persistence.SchwabBudget the limiters need."""

    async def reserve(self, interval: float) -> float: ...

    async def try_take(self, interval: float, quiet: float) -> float: ...


def _loop_time() -> float:
    return asyncio.get_running_loop().time()


class RateLimiter:
    """Spaces calls at least 60 / `calls_per_minute` seconds apart, across concurrent callers.

    Spacing rather than a token bucket: a burst after idle time is the first
    thing that would trip Schwab's limit. `now` and `sleep` are injectable so
    tests run in virtual time. With a `shared` budget each call also reserves a
    slot there; when that fails the call goes ahead on this process's spacing
    alone, so a database fault is never read as Schwab failing.
    """

    def __init__(
        self,
        calls_per_minute: int,
        *,
        now: Callable[[], float] = _loop_time,
        sleep: Callable[[float], Awaitable[None]] = asyncio.sleep,
        shared: SharedBudget | None = None,
    ) -> None:
        if calls_per_minute < 1:
            raise ValueError(f"calls_per_minute must be at least 1, got {calls_per_minute}")
        self._interval = SECONDS_PER_MINUTE / calls_per_minute
        self._now = now
        self._sleep = sleep
        self._shared = shared
        self._next_slot = 0.0
        self._lock = asyncio.Lock()

    async def acquire(self) -> None:
        """Return once the caller may make one request."""
        async with self._lock:
            delay = self._next_slot - self._now()
            if delay > 0:
                await self._sleep(delay)
            if self._shared is not None:
                await self._reserve_shared(self._shared)
            self._next_slot = self._now() + self._interval

    async def _reserve_shared(self, shared: SharedBudget) -> None:
        try:
            delay = await shared.reserve(self._interval)
        except Exception:
            logger.warning("could not reserve a slot of the shared Schwab budget", exc_info=True)
            return
        if delay > 0:
            await self._sleep(delay)


class BackgroundLimiter:
    """The limiter of a process that gives way: it calls at most `calls_per_minute`, only in
    slots of the shared budget that are free, and not until the daemon has been quiet for
    BACKGROUND_QUIET_SECONDS."""

    def __init__(
        self,
        shared: SharedBudget,
        calls_per_minute: int,
        *,
        sleep: Callable[[float], Awaitable[None]] = asyncio.sleep,
    ) -> None:
        if calls_per_minute < 1:
            raise ValueError(f"calls_per_minute must be at least 1, got {calls_per_minute}")
        self._shared = shared
        self._interval = SECONDS_PER_MINUTE / calls_per_minute
        self._sleep = sleep
        self._lock = asyncio.Lock()

    async def acquire(self) -> None:
        """Return once the caller may make one request."""
        async with self._lock:
            while (wait := await self._shared.try_take(self._interval, BACKGROUND_QUIET_SECONDS)) > 0:
                await self._sleep(wait)
