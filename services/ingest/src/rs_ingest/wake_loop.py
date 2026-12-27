"""The loop of a handler that serves requests the bot stores: a pass on every NOTIFY of its
channel, and on a poll that covers a missed one."""

import asyncio
import logging
from collections.abc import Awaitable, Callable
from contextlib import suppress

import psycopg

logger = logging.getLogger(__name__)


async def run_on_notify(
    process_once: Callable[[], Awaitable[None]],
    *,
    name: str,
    channel: str,
    conninfo: str | None,
    poll_seconds: float,
) -> None:
    """Call `process_once` until cancelled; without `conninfo` only the poll wakes it.
    `name` is what the logs call the requests."""
    wake = asyncio.Event()
    listener = None
    if conninfo is not None:
        listener = asyncio.create_task(_listen(wake, name, channel, conninfo), name=f"{channel}-listen")
    try:
        while True:
            try:
                await process_once()
            except Exception:
                logger.exception("%s request pass failed", name)
            with suppress(TimeoutError):
                await asyncio.wait_for(wake.wait(), timeout=poll_seconds)
            wake.clear()
    finally:
        if listener is not None:
            listener.cancel()
            with suppress(asyncio.CancelledError):
                await listener


async def _listen(wake: asyncio.Event, name: str, channel: str, conninfo: str) -> None:
    backoff = 1.0
    while True:
        try:
            async with await psycopg.AsyncConnection.connect(conninfo, autocommit=True) as conn:
                await conn.execute(f'LISTEN "{channel}"')
                backoff = 1.0
                wake.set()  # anything that arrived while disconnected
                async for _ in conn.notifies():
                    wake.set()
        except Exception:
            logger.warning("%s LISTEN lost - reconnecting in %.0fs", name, backoff, exc_info=True)
            await asyncio.sleep(backoff)
            backoff = min(backoff * 2, 30.0)
