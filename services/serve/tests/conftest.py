"""The real app over a real migrated TimescaleDB, called through httpx's ASGI transport."""

# ruff: noqa: F811 - fixture params named after the imported migrated_db_url
# fixture are how pytest injects it, not redefinitions.

from datetime import UTC, datetime

import httpx
import pytest

from rs_persistence.testing import migrated_db_url, session_factory  # noqa: F401
from rs_serve.app import create_app
from rs_serve.settings import ServeSettings

API_KEY = "test-key-not-a-secret"


@pytest.fixture
def auth_headers() -> dict[str, str]:
    return {"Authorization": f"Bearer {API_KEY}"}


class FixedClock:
    """A clock a test sets; it reads the same until then."""

    def __init__(self) -> None:
        self.instant = datetime(2026, 12, 1, tzinfo=UTC)

    def now(self) -> datetime:
        return self.instant


@pytest.fixture
def clock() -> FixedClock:
    return FixedClock()


@pytest.fixture
async def app(migrated_db_url, session_factory, clock):
    settings = ServeSettings(_env_file=None, rs_db_url=migrated_db_url, RS_SERVE_API_KEY=API_KEY)
    app = create_app(settings, clock)
    yield app
    await app.state.engine.dispose()


@pytest.fixture
async def client(app):
    transport = httpx.ASGITransport(app=app)
    async with httpx.AsyncClient(transport=transport, base_url="http://serve") as client:
        yield client
