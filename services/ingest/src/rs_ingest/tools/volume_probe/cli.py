"""Command line of the volume probe: `run` captures, `summary` summarises.

`run` reads the Schwab token from the database like ingest does and never writes it, and
keeps its call rate well under the one ingest shares. It first makes one cheap Schwab call
and exits non-zero if the token or Schwab does not answer. Start it detached while the
market is open and restart it freely: with the same `--out` it picks up where it stopped.
"""

import argparse
import asyncio
import logging
import sys
from pathlib import Path
from typing import Any

import httpx
from pydantic import ValidationError
from sqlalchemy.exc import SQLAlchemyError

from rs_domain import SystemClock
from rs_ingest.rate_limit import RateLimiter
from rs_ingest.settings import IngestSettings
from rs_ingest.tools.sweep_probe.preflight import PreflightError, preflight
from rs_ingest.tools.sweep_probe.tokens import ReadOnlyTokenStore
from rs_ingest.tools.volume_probe.planning import build_plan, moved_on
from rs_ingest.tools.volume_probe.runner import ProbeStopped, VolumeProbeRunner
from rs_ingest.tools.volume_probe.store import VolumeProbeDir
from rs_ingest.tools.volume_probe.summary import build_summary
from rs_observability import configure_logging
from rs_persistence import (
    SchwabTokenStore,
    UniverseRepository,
    build_engine,
    build_session_factory,
)
from rs_sources import ExchangeCalendar
from rs_sources.schwab import build_schwab_client

logger = logging.getLogger(__name__)

DEFAULT_SEED = 42
DEFAULT_POOL = 800
DEFAULT_PER_GROUP = 100
DEFAULT_COMPARE_PER_GROUP = 15
DEFAULT_CALLS_PER_MINUTE = 20
DEFAULT_REQUEST_TIMEOUT = 60.0


def _parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(prog="python -m rs_ingest.tools.volume_probe", description=__doc__)
    commands = parser.add_subparsers(dest="command", required=True)

    run = commands.add_parser("run", help="capture quotes and bars through a session and past its close")
    run.add_argument("--out", type=Path, required=True, help="output directory; reusing one resumes its run")
    run.add_argument("--seed", type=int, default=DEFAULT_SEED, help="seed of the draw (default %(default)s)")
    run.add_argument(
        "--pool", type=int, default=DEFAULT_POOL, help="company shares drawn and sized (default %(default)s)"
    )
    run.add_argument(
        "--per-group", type=int, default=DEFAULT_PER_GROUP, help="most stocks per size group (default %(default)s)"
    )
    run.add_argument(
        "--compare-per-group",
        type=int,
        default=DEFAULT_COMPARE_PER_GROUP,
        help="stocks per size group compared live (default %(default)s)",
    )
    run.add_argument(
        "--calls-per-minute",
        type=int,
        default=DEFAULT_CALLS_PER_MINUTE,
        help="Schwab calls per minute this probe may make (default %(default)s)",
    )
    run.add_argument(
        "--request-timeout",
        type=float,
        default=DEFAULT_REQUEST_TIMEOUT,
        help="seconds before a request counts as a timeout (default %(default)s)",
    )

    summary = commands.add_parser("summary", help="print counts, times, shares and ratios from an output directory")
    summary.add_argument("directory", type=Path)
    return parser


async def _run(args: argparse.Namespace) -> None:
    clock = SystemClock()
    calendar = ExchangeCalendar()
    settings = IngestSettings()
    engine = build_engine(settings.rs_db_url)
    sessions = build_session_factory(engine)
    tokens = ReadOnlyTokenStore(SchwabTokenStore(sessions))

    async def make_client() -> Any:
        client = await build_schwab_client(
            settings.schwab_api_key, settings.schwab_api_secret.get_secret_value(), tokens
        )
        client.set_timeout(httpx.Timeout(args.request_timeout))
        return client

    try:
        await preflight(make_client)
        out = VolumeProbeDir(args.out)
        plan = out.load_plan()
        if plan is None:
            async with sessions() as session:
                universe = await UniverseRepository(session).latest()
            if universe is None:
                raise ProbeStopped("no Universe is stored yet: run ingest's universe_snapshot job first")
            plan = build_plan(
                now=clock.now(),
                calendar=calendar,
                listings=universe.listings,
                seed=args.seed,
                pool_size=args.pool,
                per_group=args.per_group,
                compare_per_group=args.compare_per_group,
            )
            out.save_plan(plan)
            logger.info("plan written", extra={"out": str(args.out)})
        else:
            logger.info("resuming the plan in the output directory; --seed and the sizes are ignored")
            moved = moved_on(plan, compared_live=bool(out.rounds(plan)), now=clock.now(), calendar=calendar)
            if moved != plan:
                logger.warning(
                    "the planned session passed without a live comparison; comparing %s instead", moved.session_day
                )
                plan = moved
                out.save_plan(plan)
        await VolumeProbeRunner(
            plan=plan,
            out=out,
            make_client=make_client,
            calendar=calendar,
            limiter=RateLimiter(args.calls_per_minute),
            clock=clock,
            sleep=asyncio.sleep,
        ).run()
    finally:
        await engine.dispose()


def main(argv: list[str] | None = None) -> int:
    args = _parser().parse_args(argv)
    if args.command == "summary":
        sys.stdout.write(build_summary(args.directory, ExchangeCalendar()))
        return 0
    configure_logging("volume_probe")
    try:
        asyncio.run(_run(args))
    except (PreflightError, ProbeStopped, ValueError, ValidationError, SQLAlchemyError, OSError) as exc:
        logger.error("volume probe stopped: %s", exc)
        return 1
    return 0
