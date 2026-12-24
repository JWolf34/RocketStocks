"""The app factory. The engine is built eagerly, so a client that skips the
lifespan still gets a working app; the lifespan only disposes it.
"""

from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from typing import Any

from fastapi import Depends, FastAPI
from fastapi.security import HTTPBearer

from rs_domain import Clock
from rs_observability import HealthTracker, install_excepthooks
from rs_persistence import build_engine, build_session_factory
from rs_serve import health
from rs_serve.api import ErrorBody
from rs_serve.auth import BearerKeyMiddleware
from rs_serve.request_log import STATUS_CLASSES, RequestMiddleware
from rs_serve.routes import bars, chains, earnings, intraday, popularity, universe
from rs_serve.settings import ServeSettings
from rs_sources.calendar import ExchangeCalendar

# The middleware enforces the key; this only declares it in the OpenAPI schema.
_V1: dict[str, Any] = {
    "prefix": "/v1",
    "dependencies": [Depends(HTTPBearer(auto_error=False))],
    "responses": {401: {"model": ErrorBody, "description": "Missing or wrong key"}},
}


def create_app(settings: ServeSettings, clock: Clock) -> FastAPI:
    @asynccontextmanager
    async def lifespan(app: FastAPI) -> AsyncIterator[None]:
        install_excepthooks()  # the asyncio half - needs the server's running loop
        yield
        await app.state.engine.dispose()

    app = FastAPI(title="RocketStocks", lifespan=lifespan)
    # Pre-ping: after a database restart the first request must not fail on a dead connection.
    app.state.engine = build_engine(settings.rs_db_url, pool_pre_ping=True)
    app.state.session_factory = build_session_factory(app.state.engine)
    app.state.health = HealthTracker("serve")
    app.state.clock = clock
    app.state.calendar = ExchangeCalendar()
    app.state.probe = None  # the health check's database query while one is in flight
    app.state.counters = dict.fromkeys(STATUS_CLASSES, 0)
    # The last added runs first: the request middleware wraps the key check.
    app.add_middleware(BearerKeyMiddleware, api_key=settings.api_key.get_secret_value())
    app.add_middleware(RequestMiddleware, counters=app.state.counters)
    app.include_router(health.router)
    app.include_router(bars.router, **_V1)
    app.include_router(chains.router, **_V1)
    app.include_router(earnings.router, **_V1)
    app.include_router(intraday.router, **_V1)
    app.include_router(popularity.router, **_V1)
    app.include_router(universe.router, **_V1)
    return app
