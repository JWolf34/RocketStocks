"""The real app over a real migrated TimescaleDB, called through httpx's ASGI transport."""

# ruff: noqa: F811 - fixture params named after the imported migrated_db_url
# fixture are how pytest injects it, not redefinitions.

import httpx
import pytest

from rs_persistence.testing import migrated_db_url, session_factory  # noqa: F401
from rs_serve.app import create_app
from rs_serve.settings import ServeSettings

API_KEY = "test-key-not-a-secret"


@pytest.fixture
def auth_headers() -> dict[str, str]:
    return {"Authorization": f"Bearer {API_KEY}"}


@pytest.fixture
async def app(migrated_db_url, session_factory):
    app = create_app(ServeSettings(_env_file=None, rs_db_url=migrated_db_url, RS_SERVE_API_KEY=API_KEY))
    yield app
    await app.state.engine.dispose()


@pytest.fixture
async def client(app):
    transport = httpx.ASGITransport(app=app)
    async with httpx.AsyncClient(transport=transport, base_url="http://serve") as client:
        yield client
