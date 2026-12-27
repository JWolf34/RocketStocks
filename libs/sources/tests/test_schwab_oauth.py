"""SchwabOAuth: the sign-in URL and the callback exchange, without a network call.

A wrong-state callback is rejected before schwab-py contacts Schwab. The token
endpoint's refusals and failures are served by a stand-in for httpx's network
transport, so authlib parses them for real. The happy exchange is covered at the
handler seam.
"""

import logging
from urllib.parse import parse_qs, urlparse

import httpx
import pytest

from rs_sources.schwab import CallbackRejected, ExchangeFailed, SchwabOAuth

CALLBACK = "https://127.0.0.1:8182"


def _oauth() -> SchwabOAuth:
    return SchwabOAuth("the-key", "the-secret", CALLBACK)


async def _failed_exchange(monkeypatch, caplog, answer) -> Exception:
    """Exchange a good callback against `answer`; return what it raised."""
    requests: list[httpx.Request] = []

    def handle_request(transport, request):
        requests.append(request)
        return answer(request)

    # On the class, so that a proxy transport from the environment is covered too.
    monkeypatch.setattr(httpx.HTTPTransport, "handle_request", handle_request)
    oauth = _oauth()
    _url, context = oauth.begin()
    received = f"{CALLBACK}/?code=SECRETCODE123&state={context.state}"

    with caplog.at_level(logging.DEBUG), pytest.raises((CallbackRejected, ExchangeFailed)) as excinfo:
        await oauth.exchange(context, received)

    assert len(requests) == 1
    for text in (str(excinfo.value), caplog.text):
        assert "SECRETCODE123" not in text
        assert received not in text
    return excinfo.value


@pytest.mark.parametrize(
    ("status", "body"),
    [
        (400, "<html><body>Bad Request SECRETCODE123</body></html>"),
        (400, ""),
        (400, '{"error": "invalid_grant", "error_description": "SECRETCODE123"}'),
    ],
    ids=["html", "empty", "json-error"],
)
async def test_a_refused_code_is_a_rejected_callback(monkeypatch, caplog, status, body):
    error = await _failed_exchange(
        monkeypatch, caplog, lambda request: httpx.Response(status, text=body)
    )

    assert isinstance(error, CallbackRejected)
    assert str(error).startswith("Schwab did not accept that callback URL.")


@pytest.mark.parametrize("status", [429, 500, 503])
async def test_a_busy_or_broken_token_endpoint_is_a_failed_exchange(monkeypatch, caplog, status):
    error = await _failed_exchange(
        monkeypatch, caplog, lambda request: httpx.Response(status, text="<html></html>")
    )

    assert isinstance(error, ExchangeFailed)


async def test_a_transport_error_is_a_failed_exchange(monkeypatch, caplog):
    def refuse(request):
        raise httpx.ConnectError("connection refused", request=request)

    error = await _failed_exchange(monkeypatch, caplog, refuse)

    assert isinstance(error, ExchangeFailed)


def test_begin_returns_a_sign_in_url_for_the_app():
    url, _context = _oauth().begin()

    query = parse_qs(urlparse(url).query)
    assert urlparse(url).hostname == "api.schwabapi.com"
    assert query["client_id"] == ["the-key"]
    assert query["redirect_uri"] == [CALLBACK]


def test_each_sign_in_gets_its_own_state():
    first = _oauth().begin()[1]
    second = _oauth().begin()[1]
    assert first.state != second.state


async def test_a_callback_for_another_sign_in_is_rejected_without_leaking_it(caplog):
    oauth = _oauth()
    _url, context = oauth.begin()
    secret_code = "SECRETCODE123"
    received = f"{CALLBACK}/?code={secret_code}&state=not-the-state"

    with caplog.at_level(logging.DEBUG), pytest.raises(CallbackRejected) as excinfo:
        await oauth.exchange(context, received)

    assert secret_code not in str(excinfo.value)
    assert secret_code not in caplog.text
    assert received not in caplog.text
