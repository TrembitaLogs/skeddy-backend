"""Middleware that rejects requests with bodies larger than MAX_REQUEST_BODY_SIZE.

Two enforcement paths:
- Fast path: trust an explicit Content-Length header and reject before reading.
- Streaming path: count bytes as the ASGI receive callable yields chunks; once
  the limit is crossed, swap in a 413 response and discard whatever the wrapped
  app tries to emit.
"""

import logging

from starlette.responses import JSONResponse
from starlette.types import ASGIApp, Message, Receive, Scope, Send

logger = logging.getLogger(__name__)

MAX_REQUEST_BODY_SIZE = 1 * 1024 * 1024  # 1 MiB


def _too_large_response() -> JSONResponse:
    return JSONResponse(
        status_code=413,
        content={
            "error": {
                "code": "PAYLOAD_TOO_LARGE",
                "message": f"Request body exceeds {MAX_REQUEST_BODY_SIZE} bytes",
            }
        },
    )


class RequestBodySizeMiddleware:
    def __init__(self, app: ASGIApp) -> None:
        self.app = app

    async def __call__(self, scope: Scope, receive: Receive, send: Send) -> None:
        if scope["type"] != "http":
            await self.app(scope, receive, send)
            return

        headers = {k.decode().lower(): v.decode() for k, v in scope.get("headers", [])}
        content_length = headers.get("content-length")
        if content_length is not None:
            try:
                declared = int(content_length)
            except ValueError:
                declared = -1
            if declared > MAX_REQUEST_BODY_SIZE:
                await _too_large_response()(scope, receive, send)
                return

        received = 0
        rejected = False

        async def limited_receive() -> Message:
            nonlocal received, rejected
            if rejected:
                return {"type": "http.disconnect"}
            message = await receive()
            if message["type"] == "http.request":
                body = message.get("body", b"")
                received += len(body)
                if received > MAX_REQUEST_BODY_SIZE:
                    rejected = True
                    return {"type": "http.disconnect"}
            return message

        async def guarded_send(message: Message) -> None:
            if rejected:
                return
            await send(message)

        await self.app(scope, limited_receive, guarded_send)

        if rejected:
            await _too_large_response()(scope, receive, send)
