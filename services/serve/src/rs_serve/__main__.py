"""Entry point: `python -m rs_serve`.

A missing or unusable setting is a loud exit 1. A database that is down does not
stop the daemon: requests fail and /health reports it until it is back.
"""

import logging
import sys

import uvicorn
from pydantic import ValidationError

from rs_domain import SystemClock
from rs_observability import (
    LabeledDictCounterCollector,
    configure_logging,
    install_excepthooks,
    log_version,
    start_metrics_server,
)
from rs_serve.app import create_app
from rs_serve.settings import ServeSettings

logger = logging.getLogger(__name__)


def main() -> int:
    configure_logging("serve")
    log_version()
    install_excepthooks()  # sys/threading; the asyncio half joins in the app's lifespan
    try:
        settings = ServeSettings()
    except ValidationError as exc:
        logger.error("invalid configuration: %s", exc)
        return 1
    app = create_app(settings, SystemClock())
    start_metrics_server(
        settings.metrics_port,
        [LabeledDictCounterCollector("http_requests", "status", app.state.counters)],
    )
    logger.info("rs_serve starting: %s:%d", settings.host, settings.port)
    # log_config=None keeps uvicorn's records on the one JSON stream.
    uvicorn.run(app, host=settings.host, port=settings.port, log_config=None, access_log=False)
    return 0


if __name__ == "__main__":
    sys.exit(main())
