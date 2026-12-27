"""One HTTP request is one unit of work.

A fresh correlation_id is bound to every record the request logs and echoed as
X-Correlation-ID, so a caller's report can be joined to the records that served
it. An unhandled error is answered here, inside that unit of work, so its
traceback and its clean 500 carry the same id. The "request completed" record
replaces uvicorn's access line, which would carry none.
"""

import logging

from starlette.middleware.base import BaseHTTPMiddleware, RequestResponseEndpoint
from starlette.requests import Request
from starlette.responses import JSONResponse, Response
from starlette.types import ASGIApp

from rs_observability import unit_of_work

logger = logging.getLogger(__name__)

CORRELATION_HEADER = "X-Correlation-ID"
STATUS_CLASSES = ("2xx", "3xx", "4xx", "5xx")


class RequestMiddleware(BaseHTTPMiddleware):
    """Outermost middleware, so rejected requests are logged and counted too."""

    def __init__(self, app: ASGIApp, counters: dict[str, int]) -> None:
        super().__init__(app)
        self._counters = counters

    async def dispatch(self, request: Request, call_next: RequestResponseEndpoint) -> Response:
        with unit_of_work(method=request.method, route=request.url.path) as correlation_id:
            try:
                response = await call_next(request)
            except Exception:
                logger.exception("unhandled error serving request")
                response = JSONResponse({"detail": "internal server error"}, status_code=500)
            response.headers[CORRELATION_HEADER] = correlation_id
            self._counters[f"{response.status_code // 100}xx"] += 1
            logger.info("request completed", extra={"status": response.status_code})
            return response
