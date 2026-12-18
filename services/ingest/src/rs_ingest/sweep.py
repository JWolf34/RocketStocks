"""sweep: a Schwab job's passes in order, each starting when the one before finishes, then judged once.

The evening runs chains, then daily bars, then Outcomes and the Track record; the morning runs
its one chain pass through the same code. A stage that fails (a stock's
bars, a database error, a Tombstone-heavy chain pass) does not hold back the stages after it,
because each of them reads what is stored and skips what is recorded: the failure is kept and
raised once the last stage has run. A dead or missing Schwab token is the exception: it ends
the run at once, the daemon pauses Schwab jobs, and the whole run is owed again once sign-in
reopens the gate, when every stage skips what it had already finished.

The Universe and the earnings snapshot are their own jobs and run beside the evening sequence.
"""

import logging
from collections.abc import Awaitable, Callable, Sequence

from rs_observability import QuietFailure
from rs_sources.schwab import TOKEN_ERRORS

logger = logging.getLogger(__name__)

Stage = Callable[[], Awaitable[object]]


async def run_sweep(
    stages: Sequence[tuple[str, Stage]], judge: Callable[[Exception | None], Awaitable[None]]
) -> None:
    """Run `stages` in order, then `judge` the job's Schwab passes, once, after the last.

    `judge` raises `SourceFailed` when Schwab is failing (it has pinged Ops already); it gets the
    first stage failure to chain from. What the job raises, most telling first: Schwab failing,
    then a stage failure that must ping, then a quiet stage failure.
    """
    failures: list[Exception] = []
    for name, stage in stages:
        try:
            await stage()
        except TOKEN_ERRORS:
            raise  # the daemon pauses Schwab jobs on a dead or missing token
        except Exception as exc:
            logger.exception("stage %s failed; the stages after it still run", name)
            failures.append(exc)
    await judge(failures[0] if failures else None)
    if failures:
        loud = [exc for exc in failures if not isinstance(exc, QuietFailure)]
        raise (loud or failures)[0]
