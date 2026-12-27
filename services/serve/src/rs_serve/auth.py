"""One static bearer key in front of every route but the health check.

Enforced in middleware, not per route, so the docs pages, the OpenAPI schema and
unknown paths are covered too. A missing and a wrong key get the same answer.
"""

import hmac

from starlette.middleware.base import BaseHTTPMiddleware, RequestResponseEndpoint
from starlette.requests import Request
from starlette.responses import JSONResponse, Response
from starlette.types import ASGIApp

HEALTH_PATH = "/health"


class BearerKeyMiddleware(BaseHTTPMiddleware):
    def __init__(self, app: ASGIApp, api_key: str) -> None:
        super().__init__(app)
        self._api_key = api_key.encode()

    async def dispatch(self, request: Request, call_next: RequestResponseEndpoint) -> Response:
        if request.url.path != HEALTH_PATH and not self._authorised(request):
            return JSONResponse(
                {"detail": "unauthorized"}, status_code=401, headers={"WWW-Authenticate": "Bearer"}
            )
        return await call_next(request)

    def _authorised(self, request: Request) -> bool:
        scheme, _, key = request.headers.get("Authorization", "").partition(" ")
        # Headers are decoded as latin-1; compare the bytes that arrived, in constant time.
        return scheme.lower() == "bearer" and hmac.compare_digest(key.encode("latin-1"), self._api_key)
