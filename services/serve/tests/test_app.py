"""What holds for every route: the key, the health check, correlation IDs, clean 500s."""

import asyncio
import uuid

import pytest
from sqlalchemy import text
from sqlalchemy.ext.asyncio import async_sessionmaker

from rs_observability.testing import (
    captured_json_stream,
    captured_ops_pings,
    json_records,
)
from rs_persistence import build_engine
from rs_serve import health


@pytest.fixture
def json_stream():
    with captured_json_stream("serve") as buffer:
        yield buffer


@pytest.mark.parametrize("path", ["/v1/bars/AAA", "/docs", "/redoc", "/openapi.json", "/nowhere"])
@pytest.mark.parametrize(
    "authorization",
    [None, "", "Bearer", "Bearer wrong-key-wrong-key", "Basic test-key-not-a-secret", "test-key-not-a-secret"],
)
async def test_every_route_but_health_gives_the_same_401(client, path, authorization):
    headers = {} if authorization is None else {"Authorization": authorization}

    response = await client.get(path, headers=headers)

    assert response.status_code == 401
    assert response.json() == {"detail": "unauthorized"}
    assert response.headers["www-authenticate"] == "Bearer"
    uuid.UUID(response.headers["x-correlation-id"])


async def test_a_non_ascii_key_is_a_401(client):
    response = await client.get("/openapi.json", headers={"Authorization": "Bearer kéy".encode("latin-1")})

    assert response.status_code == 401


async def test_the_schema_declares_the_bearer_key(client, auth_headers):
    schema = (await client.get("/openapi.json", headers=auth_headers)).json()

    assert schema["components"]["securitySchemes"] == {"HTTPBearer": {"type": "http", "scheme": "bearer"}}
    assert schema["paths"]["/v1/bars/{symbol}"]["get"]["security"] == [{"HTTPBearer": []}]
    assert schema["paths"]["/v1/intraday-readings/{symbol}"]["get"]["security"] == [{"HTTPBearer": []}]
    assert "/health" not in schema["paths"]
    assert (await client.get("/docs", headers=auth_headers)).status_code == 200


async def test_health_needs_no_key(client):
    response = await client.get("/health")

    assert response.status_code == 200
    assert response.json() == {"status": "ok"}
    uuid.UUID(response.headers["x-correlation-id"])


async def test_a_lost_database_is_unhealthy_and_pings_once_each_way(app, client):
    working = app.state.session_factory
    lost = build_engine("postgresql+psycopg://nobody:nothing@127.0.0.1:1/none")
    with captured_ops_pings() as pings:
        app.state.session_factory = async_sessionmaker(lost)
        first, second = await client.get("/health"), await client.get("/health")
        app.state.session_factory = working
        recovered = await client.get("/health")
    await lost.dispose()

    assert (first.status_code, second.status_code, recovered.status_code) == (503, 503, 200)
    assert first.json() == {"detail": "database unreachable"}
    assert pings == [
        "Serve database is failing (OperationalError). See the serve logs.",
        "Serve database recovered.",
    ]


async def test_a_dropped_database_connection_is_replaced(client, session_factory, auth_headers):
    assert (await client.get("/health")).status_code == 200
    # What a database restart does to the pooled connection.
    async with session_factory() as s:
        await s.execute(
            text(
                "SELECT pg_terminate_backend(pid) FROM pg_stat_activity"
                " WHERE datname = current_database() AND pid <> pg_backend_pid()"
            )
        )

    assert (await client.get("/v1/bars/AAA", headers=auth_headers)).status_code == 404


async def test_a_hung_database_is_unhealthy_until_it_answers(app, client, monkeypatch):
    answers = asyncio.Event()
    probes = []

    class Hung:
        """A query that neither returns nor can be cancelled until the server answers."""

        def __init__(self):
            probes.append(self)

        async def __aenter__(self):
            return self

        async def __aexit__(self, *exc):
            return None

        async def execute(self, statement):
            while not answers.is_set():
                try:
                    await answers.wait()
                except asyncio.CancelledError:
                    pass

    monkeypatch.setattr(health, "TIMEOUT_SECONDS", 0.01)
    app.state.session_factory = Hung
    with captured_ops_pings() as pings:
        first, second = await client.get("/health"), await client.get("/health")
        assert len(probes) == 1  # the second check waited on the first's probe
        answers.set()
        recovered = await client.get("/health")

    assert (first.status_code, second.status_code, recovered.status_code) == (503, 503, 200)
    assert pings == [
        "Serve database is failing (TimeoutError). See the serve logs.",
        "Serve database recovered.",
    ]


async def test_each_request_is_logged_under_its_own_id(client, auth_headers, json_stream):
    first = await client.get("/v1/bars/AAA", headers=auth_headers)
    second = await client.get("/v1/bars/AAA")

    records = [r for r in json_records(json_stream) if r["event"] == "request completed"]
    assert [(r["correlation_id"], r["status"], r["route"], r["service"]) for r in records] == [
        (first.headers["x-correlation-id"], 404, "/v1/bars/AAA", "serve"),
        (second.headers["x-correlation-id"], 401, "/v1/bars/AAA", "serve"),
    ]
    assert first.headers["x-correlation-id"] != second.headers["x-correlation-id"]


async def test_an_unhandled_error_is_a_clean_500_that_keeps_the_id(
    app, client, auth_headers, json_stream
):
    @app.get("/boom")
    async def boom():
        raise RuntimeError("planted failure: secret-internals")

    response = await client.get("/boom", headers=auth_headers)

    assert response.status_code == 500
    assert response.json() == {"detail": "internal server error"}
    (record,) = [r for r in json_records(json_stream) if r["event"] == "unhandled error serving request"]
    assert record["correlation_id"] == response.headers["x-correlation-id"]
    assert "RuntimeError: planted failure: secret-internals" in record["exception"]
    assert app.state.counters["5xx"] == 1
