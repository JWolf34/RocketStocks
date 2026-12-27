"""Back-off for rows that just failed: each is left alone for a while."""

from datetime import datetime, timedelta

from rs_domain import Clock


class RetryGate:
    """By row id, in memory: a restart retries at once."""

    def __init__(self, clock: Clock, gap: timedelta) -> None:
        self._clock = clock
        self._gap = gap
        self._not_before: dict[int, datetime] = {}

    def hold(self, row_id: int) -> None:
        self._not_before[row_id] = self._clock.now() + self._gap

    def held(self, row_id: int) -> bool:
        not_before = self._not_before.get(row_id)
        return not_before is not None and not_before > self._clock.now()
