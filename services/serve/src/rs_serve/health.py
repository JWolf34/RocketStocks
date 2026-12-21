"""GET /health: the one route without a key, for the container health check.

Healthy means the database answers. Losing it pings the operator once, and once
more when it is back.
"""

import asyncio
import logging

from fastapi import APIRouter, HTTPException, Request
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker
from starlette.datastructures import State

from rs_serve.auth import HEALTH_PATH

logger = logging.getLogger(__name__)

SUBJECT = "Serve database"
# Under the container check's own 5 seconds, so a hung database is still reported.
TIMEOUT_SECONDS = 3.0

router = APIRouter()


async def _probe(session_factory: async_sessionmaker[AsyncSession]) -> None:
    async with session_factory() as session:
        await session.execute(text("SELECT 1"))


async def _database_failure(state: State) -> str | None:
    """Why the database did not answer, or None when it did.

    A probe that overruns is left running, not cancelled: cancelling a query on a
    hung server blocks too. Later checks wait on that same probe, so a hung database
    holds one connection, not one per check.
    """
    if state.probe is None or state.probe.done():
        state.probe = asyncio.create_task(_probe(state.session_factory))
    done, _ = await asyncio.wait({state.probe}, timeout=TIMEOUT_SECONDS)
    if not done:
        return TimeoutError.__name__
    failure = state.probe.exception()
    if failure is None:
        return None
    logger.warning("database unreachable", exc_info=failure)
    return type(failure).__name__


@router.get(HEALTH_PATH, include_in_schema=False)
async def health(request: Request) -> dict[str, str]:
    tracker = request.app.state.health
    failure = await _database_failure(request.app.state)
    if failure is not None:
        await tracker.report_failed(SUBJECT, failure)
        raise HTTPException(503, "database unreachable")
    await tracker.report_ok(SUBJECT)
    return {"status": "ok"}
