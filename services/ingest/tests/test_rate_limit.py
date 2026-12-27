"""The shared Schwab budget: spacing across concurrent callers, in virtual time."""

import asyncio

import pytest

from rs_ingest.rate_limit import (
    BACKGROUND_QUIET_SECONDS,
    BackgroundLimiter,
    RateLimiter,
)
from rs_persistence import SchwabBudget


class VirtualTime:
    def __init__(self) -> None:
        self.t = 0.0
        self.sleeps: list[float] = []

    def now(self) -> float:
        return self.t

    async def sleep(self, seconds: float) -> None:
        self.sleeps.append(seconds)
        self.t += seconds


def _limiter(per_minute: int, time: VirtualTime) -> RateLimiter:
    return RateLimiter(per_minute, now=time.now, sleep=time.sleep)


async def test_the_first_call_is_free_and_later_ones_are_spaced():
    time = VirtualTime()
    limiter = _limiter(120, time)  # one every half second

    for _ in range(4):
        await limiter.acquire()

    assert time.sleeps == pytest.approx([0.5, 0.5, 0.5])


async def test_time_spent_elsewhere_counts_toward_the_spacing():
    time = VirtualTime()
    limiter = _limiter(60, time)
    await limiter.acquire()
    time.t += 0.25  # the caller's own request took a quarter second

    await limiter.acquire()

    assert time.sleeps == pytest.approx([0.75])


async def test_an_idle_limiter_does_not_bank_a_burst():
    time = VirtualTime()
    limiter = _limiter(60, time)
    await limiter.acquire()
    time.t += 600  # idle for ten minutes

    await limiter.acquire()
    await limiter.acquire()

    assert time.sleeps == pytest.approx([1.0])


async def test_concurrent_callers_share_one_budget():
    time = VirtualTime()
    limiter = _limiter(60, time)

    await asyncio.gather(*(limiter.acquire() for _ in range(5)))

    assert time.t == pytest.approx(4.0)  # five calls, four one-second gaps


@pytest.mark.parametrize("calls", [0, -1])
def test_rejects_a_budget_below_one_call_a_minute(calls):
    with pytest.raises(ValueError, match="at least 1"):
        RateLimiter(calls)


class FakeBudget:
    """The shared budget's answers, scripted."""

    def __init__(self, reserve: list[float | Exception] = (), take: list[float] = ()) -> None:
        self.reserved: list[float] = []
        self.taken: list[tuple[float, float]] = []
        self._reserve = list(reserve)
        self._take = list(take)

    async def reserve(self, interval: float) -> float:
        self.reserved.append(interval)
        answer = self._reserve.pop(0)
        if isinstance(answer, Exception):
            raise answer
        return answer

    async def try_take(self, interval: float, quiet: float) -> float:
        self.taken.append((interval, quiet))
        return self._take.pop(0)


async def test_a_shared_budget_is_reserved_and_waited_for():
    time = VirtualTime()
    budget = FakeBudget(reserve=[0.0, 3.0])
    limiter = RateLimiter(120, now=time.now, sleep=time.sleep, shared=budget)

    await limiter.acquire()
    await limiter.acquire()

    assert budget.reserved == [0.5, 0.5]
    assert time.sleeps == pytest.approx([0.5, 3.0])


async def test_a_shared_budget_that_fails_leaves_this_processs_spacing():
    time = VirtualTime()
    limiter = RateLimiter(120, now=time.now, sleep=time.sleep, shared=FakeBudget(reserve=[OSError(), OSError()]))

    await limiter.acquire()
    await limiter.acquire()

    assert time.sleeps == pytest.approx([0.5])


async def test_a_background_caller_waits_until_a_slot_is_free():
    time = VirtualTime()
    budget = FakeBudget(take=[29.0, 0.5, 0.0])

    await BackgroundLimiter(budget, 120, sleep=time.sleep).acquire()

    assert time.sleeps == [29.0, 0.5]
    assert budget.taken == [(0.5, BACKGROUND_QUIET_SECONDS)] * 3


async def test_the_stored_budget_spaces_processes_and_the_background_one_gives_way(session_factory):
    daemon, backfill = SchwabBudget(session_factory), SchwabBudget(session_factory)

    assert await backfill.try_take(0.01, 60.0) == 0.0  # an idle budget
    assert await daemon.reserve(100.0) < 0.1  # the next free slot, at once
    assert await daemon.reserve(100.0) == pytest.approx(100.0, abs=2.0)  # spaced after it
    # While the daemon holds slots ahead the background caller gets none.
    assert await backfill.try_take(0.01, 60.0) > 100.0


async def test_the_background_caller_stands_back_after_the_daemons_last_call(session_factory):
    daemon, backfill = SchwabBudget(session_factory), SchwabBudget(session_factory)
    await daemon.reserve(0.01)
    await asyncio.sleep(0.05)  # the slot is free again, the daemon called a moment ago

    assert await backfill.try_take(0.01, 60.0) == pytest.approx(60.0, abs=2.0)
    assert await backfill.try_take(0.01, 0.02) == 0.0
