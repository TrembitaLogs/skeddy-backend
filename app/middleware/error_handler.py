"""Centralized exception handlers for unified error response format.

All error responses follow the format defined in the API Contract:
    {"error": {"code": "ERROR_CODE", "message": "Human-readable description"}}
"""

import logging
from typing import Any

import sentry_sdk
from fastapi import FastAPI, Request
from fastapi.exceptions import RequestValidationError
from fastapi.responses import JSONResponse
from starlette.exceptions import HTTPException

from app.middleware.request_id import request_id_ctx
from app.schemas.errors import ERROR_MESSAGES, api_error_response

logger = logging.getLogger(__name__)

# ERROR_MESSAGES is re-exported here for backwards compatibility with any
# callers that import it from this module. The canonical source is
# app/schemas/errors.py.
__all__ = ["ERROR_MESSAGES", "register_exception_handlers"]


# Codes from third-party libraries (e.g. FastAPI's built-in HTTPBearer raising
# "Not authenticated") that we accept passing through unmapped — they're not
# real ERROR_MESSAGES keys but legacy edge cases. Anything else triggers our
# strict path through api_error_response.
_LEGACY_PASSTHROUGH_DETAILS = {"Not authenticated"}


def _extract_error_info(detail: Any) -> tuple[str, str]:
    """Extract error code and human-readable message from HTTPException detail.

    Supports three detail formats:
    - str: treated as error code, message looked up from ERROR_MESSAGES
    - dict: expects {"code": ..., "message": ...} (message optional)
    - other: converted to string, code set to "UNKNOWN"
    """
    if isinstance(detail, str):
        code = detail
        message = ERROR_MESSAGES.get(code, code)
    elif isinstance(detail, dict):
        code = detail.get("code", "UNKNOWN")
        message = str(detail.get("message", ERROR_MESSAGES.get(code, code)))
    else:
        code = "UNKNOWN"
        message = str(detail)
    return code, message


async def http_exception_handler(request: Request, exc: Exception) -> JSONResponse:
    """Handle HTTPException with unified JSON error format."""
    assert isinstance(exc, HTTPException)
    code, message = _extract_error_info(exc.detail)
    # Codes that exist in ERROR_MESSAGES go through the strict emitter so the
    # message always matches the canonical source. Dict-detail handlers
    # (e.g. /rides/events) and legacy third-party strings bypass the lookup.
    if isinstance(exc.detail, str) and code in ERROR_MESSAGES:
        response = api_error_response(exc.status_code, code)
    else:
        response = JSONResponse(
            status_code=exc.status_code,
            content={"error": {"code": code, "message": message}},
        )
    response.headers.update(exc.headers or {})
    return response


async def validation_exception_handler(request: Request, exc: Exception) -> JSONResponse:
    """Handle Pydantic RequestValidationError with unified JSON error format."""
    assert isinstance(exc, RequestValidationError)
    details = [
        {
            "field": ".".join(str(loc) for loc in err["loc"]),
            "message": err["msg"],
        }
        for err in exc.errors()
    ]
    return api_error_response(422, "VALIDATION_ERROR", details=details)


async def general_exception_handler(request: Request, exc: Exception) -> JSONResponse:
    """Handle unhandled exceptions with logging and Sentry reporting.

    Never exposes internal error details to the client (security).
    """
    request_id = request_id_ctx.get(None)

    logger.error("Unhandled exception: %s", exc, exc_info=True)

    if request_id:
        sentry_sdk.set_tag("request_id", request_id)
    sentry_sdk.capture_exception(exc)

    return api_error_response(500, "INTERNAL_ERROR")


def register_exception_handlers(app: FastAPI) -> None:
    """Register all centralized exception handlers on the FastAPI app."""
    app.add_exception_handler(HTTPException, http_exception_handler)
    app.add_exception_handler(RequestValidationError, validation_exception_handler)
    app.add_exception_handler(Exception, general_exception_handler)
