"""The nightly Track record run: `rs_ingest.outcomes` as a subprocess of the same image, the
last stage of the evening sweep (`rs_ingest.sweep`).

It runs out of process on purpose. Replaying the rules over the stored Popularity and
intraday readings is CPU-heavy Python that would stall the daemon's event loop, and
holding that history would bloat the daemon's memory. The subprocess gets only what it
needs (the database URL, logging settings and the Volume surge variables), never the
Schwab secrets.
"""

import asyncio
import logging
import os
import sys
from collections.abc import Mapping, Sequence

from rs_ingest.outcomes import DSN_VARIABLE
from rs_ingest.settings import VolumeSurgeVariables

logger = logging.getLogger(__name__)

COMMAND = (sys.executable, "-m", "rs_ingest.outcomes")
PASSED_ENVIRONMENT = (
    "PATH",
    "TZ",
    "RS_LOG_FORMAT",
    "RS_LOG_LEVEL",
    # What the Volume surge replay judges by, as the daemon does.
    *(str(field.validation_alias) for field in VolumeSurgeVariables.model_fields.values()),
)


def subprocess_environment(source: Mapping[str, str], db_url: str) -> dict[str, str]:
    return {name: source[name] for name in PASSED_ENVIRONMENT if name in source} | {DSN_VARIABLE: db_url}


async def run_outcomes(
    db_url: str, command: Sequence[str] = COMMAND, environ: Mapping[str, str] | None = None
) -> None:
    """Run the Outcomes and Track record to completion; a non-zero exit raises, so the
    evening sweep's failure metrics and Ops pings see it."""
    process = await asyncio.create_subprocess_exec(
        *command, env=subprocess_environment(os.environ if environ is None else environ, db_url)
    )
    try:
        code = await process.wait()
    except asyncio.CancelledError:
        # The daemon's timeout or shutdown: never leave the subprocess running unsupervised.
        process.kill()
        await process.wait()
        raise
    if code != 0:
        raise RuntimeError(f"the Outcomes and Track record run exited with status {code}")
    logger.info("the Outcomes and Track record run finished")
