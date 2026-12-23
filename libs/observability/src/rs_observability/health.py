"""Source health: ok/failed reports in, one Ops ping per transition out.

A subject (a source such as ApeWisdom, or an ingest job) pings once when it
starts failing and once when it clears; repeated reports in the same state say
nothing. State lives in process, so after a restart a still-failing subject
pings once more.

A failure here is a source failing, or more than about 5% of a sweep's
per-stock requests failing, each sweep judged against its own requests. One
stock failing (a 404, no data for that symbol) is never reported as a failure
of its source: the caller reports such an answer as ok, because the source did
answer.
"""

import logging
from dataclasses import dataclass
from enum import StrEnum

from rs_observability.ops import notify_ops

logger = logging.getLogger(__name__)

# A sweep is failing above this share of failed requests ("about 5%").
MAX_FAILED_SHARE = 0.05
# ... and never on fewer failures than this: one stock failing must not ping on its own.
MIN_SWEEP_FAILURES = 2


class Source(StrEnum):
    """The outside systems an Ops ping can name; the value is the ping's subject."""

    APEWISDOM = "ApeWisdom"
    SCHWAB = "Schwab"
    # The 15-minute batch quotes, judged a poll at a time: single quotes succeeding in between
    # must not report a failing poll as recovered.
    SCHWAB_INTRADAY = "Schwab intraday quotes"
    NASDAQ = "Nasdaq"
    # The symbol files, on another host than the earnings API: each fails and recovers on its own,
    # and the listing files apart from `options.txt` (one failing night must not hide the other's).
    NASDAQ_TRADER = "Nasdaq Trader"
    NASDAQ_OPTIONS = "Nasdaq options list"
    CBOE = "Cboe"
    EDGAR = "EDGAR"
    DISCORD = "Discord"


class QuietFailure(Exception):
    """A job failure that must not raise an Ops ping of its own.

    Raised when the cause was already pinged as a source failure, or is a few
    stocks' (which never ping). The daemon still logs and counts the run as failed.
    """


class SourceFailed(QuietFailure):
    """A source failure that was already reported through a `HealthTracker`."""

    def __init__(self, source: str) -> None:
        super().__init__(f"{source} is failing")
        self.source = source


class SweepVerdict(StrEnum):
    HEALTHY = "healthy"
    FAILING = "failing"
    INCONCLUSIVE = "inconclusive"


@dataclass
class SweepTally:
    """The outcome of every per-stock request in one sweep.

    `source_wide` marks a failure that speaks for the whole source however few
    requests were made, such as being rate limited. `unit` names what one entry
    counts, for the Ops ping.
    """

    attempted: int = 0
    failed: int = 0
    source_wide: bool = False
    unit: str = "requests"

    def record_ok(self) -> None:
        self.attempted += 1

    def record_failure(self, *, source_wide: bool = False) -> None:
        self.attempted += 1
        self.failed += 1
        self.source_wide = self.source_wide or source_wide

    @property
    def verdict(self) -> SweepVerdict:
        if self.source_wide:
            return SweepVerdict.FAILING
        if self.attempted == 0:
            return SweepVerdict.INCONCLUSIVE
        if self.failed / self.attempted <= MAX_FAILED_SHARE:
            return SweepVerdict.HEALTHY
        if self.failed >= MIN_SWEEP_FAILURES:
            return SweepVerdict.FAILING
        # One failure over the share, in a small sweep: could be one stock; say nothing.
        return SweepVerdict.INCONCLUSIVE


class HealthTracker:
    """Per-process failing/ok state per subject, pinging on each transition.

    `service` names whose logs to read ("ingest", "bot"). State is flipped
    before the ping is awaited, so concurrent reports ping once.
    """

    def __init__(self, service: str) -> None:
        self._service = service
        self._failing: set[str] = set()

    def is_failing(self, subject: str) -> bool:
        return subject in self._failing

    async def report_ok(self, subject: str) -> None:
        if subject not in self._failing:
            return
        self._failing.discard(subject)
        logger.info("%s recovered", subject)
        await notify_ops(f"{subject} recovered.")

    async def report_failed(self, subject: str, reason: str) -> None:
        """`reason` goes into the ping: pass an exception type or a count, never exception text
        (it can carry URLs or credentials)."""
        if subject in self._failing:
            return
        self._failing.add(subject)
        logger.warning("%s is failing (%s)", subject, reason)
        await notify_ops(f"{subject} is failing ({reason}). See the {self._service} logs.")

    async def report_sweep(self, subject: str, *tallies: SweepTally) -> bool:
        """Judge finished sweeps of one subject, each against its own requests, in one report;
        True when the subject is failing because of them.

        One failing sweep fails the subject, and a healthy one clears it only when none failed,
        so sweeps run back to back ping once, not a failure and a recovery minutes apart.
        """
        verdicts = [tally.verdict for tally in tallies]
        if SweepVerdict.FAILING in verdicts:
            failing = [tally for tally in tallies if tally.verdict is SweepVerdict.FAILING]
            await self.report_failed(
                subject, ", ".join(f"{tally.failed} of {tally.attempted} {tally.unit} failed" for tally in failing)
            )
            return True
        if SweepVerdict.HEALTHY in verdicts:
            await self.report_ok(subject)
        return False
