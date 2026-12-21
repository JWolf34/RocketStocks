"""GET /health: the one route without a key, for the container health check.

Healthy means the database answers. Losing it pings the operator once, and once
more when it is back.
"""

import asyncio
import logging

from fastapi import APIRouter, HTTPException, Request
from sqlalchemy import text

from rs_serve.auth import HEALTH_PATH

logger = logging.getLogger(__name__)

SUBJECT = "Serve database"
# Under the container check's own 5 seconds, so a hung database is still reported.
TIMEOUT_SECONDS = 3.0

router = APIRouter()


@router.get(HEALTH_PATH, include_in_schema=False)
async def health(request: Request) -> dict[str, str]:
    tracker = request.app.state.health
    try:
        async with asyncio.timeout(TIMEOUT_SECONDS), request.app.state.session_factory() as session:
            await session.execute(text("SELECT 1"))
    except Exception as exc:
        logger.warning("database unreachable", exc_info=exc)
        await tracker.report_failed(SUBJECT, type(exc).__name__)
        raise HTTPException(503, "database unreachable") from exc
    await tracker.report_ok(SUBJECT)
    return {"status": "ok"}
