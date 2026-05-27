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
from app.schemas.errors import ERROR_MESSAGES

logger = logging.getLogger(__name__)

# ERROR_MESSAGES is re-exported here for backwards compatibility with any
# callers that import it from this module. The canonical source is
# app/schemas/errors.py.
__all__ = ["ERROR_MESSAGES", "register_exception_handlers"]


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
    return JSONResponse(
        status_code=exc.status_code,
        content={"error": {"code": code, "message": message}},
    )


async def validation_exception_handler(request: Request, exc: Exception) -> JSONResponse:
    """Handle Pydantic RequestValidationError with unified JSON error format."""
    assert isinstance(exc, RequestValidationError)
    details = []
    for err in exc.errors():
        details.append(
            {
                "field": ".".join(str(loc) for loc in err["loc"]),
                "message": err["msg"],
            }
        )

    return JSONResponse(
        status_code=422,
        content={
            "error": {
                "code": "VALIDATION_ERROR",
                "message": "Invalid request data",
                "details": details,
            }
        },
    )


async def general_exception_handler(request: Request, exc: Exception) -> JSONResponse:
    """Handle unhandled exceptions with logging and Sentry reporting.

    Never exposes internal error details to the client (security).
    """
    request_id = request_id_ctx.get(None)

    logger.error("Unhandled exception: %s", exc, exc_info=True)

    if request_id:
        sentry_sdk.set_tag("request_id", request_id)
    sentry_sdk.capture_exception(exc)

    return JSONResponse(
        status_code=500,
        content={"error": {"code": "INTERNAL_ERROR", "message": "Internal server error"}},
    )


def register_exception_handlers(app: FastAPI) -> None:
    """Register all centralized exception handlers on the FastAPI app."""
    app.add_exception_handler(HTTPException, http_exception_handler)
    app.add_exception_handler(RequestValidationError, validation_exception_handler)
    app.add_exception_handler(Exception, general_exception_handler)
