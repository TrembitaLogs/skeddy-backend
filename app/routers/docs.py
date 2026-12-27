"""Documentation for client developers: the API contract and Swagger UI.

Has its own login, separate from the admin panel. The HTML pages are private files
on the server (DOCS_DIR), not part of this repository.
"""

import asyncio
import secrets
from pathlib import Path
from typing import Annotated

from fastapi import APIRouter, Depends, HTTPException, Request
from fastapi.concurrency import run_in_threadpool
from fastapi.responses import FileResponse, HTMLResponse, JSONResponse
from fastapi.security import HTTPBasic, HTTPBasicCredentials
from redis.asyncio import Redis

from app.config import settings
from app.dependencies.redis import get_redis
from app.services.auth_service import (
    clear_login_attempts,
    record_failed_login,
    reserve_login_attempt,
    verify_password,
)

# Exact version + SRI: the CDN cannot swap the JS that runs on this page.
# To upgrade, take the file hashes from
# https://data.jsdelivr.com/v1/packages/npm/swagger-ui-dist@<version>?structure=flat
SWAGGER_UI_CDN = "https://cdn.jsdelivr.net/npm/swagger-ui-dist@5.36.0"
SWAGGER_UI_CSS_SRI = "sha256-frn1oSXkvJs/C3GGm2bRo9fFAfly9T1E75HCrmxb2l4="
SWAGGER_UI_JS_SRI = "sha256-sWTFoiU15A2uCMACcWdKZ+Q37BlQmMVfzt+P+sesPIg="

SWAGGER_HTML = f"""<!DOCTYPE html>
<html lang="en">
<head>
    <title>Skeddy API - Swagger</title>
    <link rel="stylesheet" href="{SWAGGER_UI_CDN}/swagger-ui.css"
        integrity="{SWAGGER_UI_CSS_SRI}" crossorigin="anonymous">
</head>
<body>
    <div id="swagger-ui"></div>
    <script src="{SWAGGER_UI_CDN}/swagger-ui-bundle.js"
        integrity="{SWAGGER_UI_JS_SRI}" crossorigin="anonymous"></script>
    <script>
    SwaggerUIBundle({{
        url: "/docs/openapi.json",
        dom_id: "#swagger-ui",
        presets: [SwaggerUIBundle.presets.apis, SwaggerUIBundle.SwaggerUIStandalonePreset],
        layout: "BaseLayout"
    }});
    </script>
</body>
</html>
"""

_basic = HTTPBasic(auto_error=False)

# One password check at a time in a process. Every request carries the password, and an
# attempt counts until its check ends: pages opened together would lock a correct login.
_login_check = asyncio.Lock()


def docs_enabled() -> None:
    if not settings.DOCS_PASSWORD:
        raise HTTPException(status_code=404)


async def require_docs_login(
    request: Request,
    credentials: Annotated[HTTPBasicCredentials | None, Depends(_basic)],
    redis: Annotated[Redis, Depends(get_redis)],
) -> None:
    denied = HTTPException(
        status_code=401,
        detail="Documentation login required",
        headers={"WWW-Authenticate": 'Basic realm="Skeddy docs", charset="UTF-8"'},
    )
    if credentials is None:
        raise denied

    # Per client IP, as in the admin login: one shared account must not be lockable by name.
    attempt_key = f"docs:{request.client.host if request.client else 'unknown'}"
    async with _login_check:
        attempts = await reserve_login_attempt(redis, attempt_key)
        if attempts is None:  # no Redis, no limit on guesses
            raise HTTPException(status_code=503, detail="SERVICE_UNAVAILABLE")
        name_ok = secrets.compare_digest(
            credentials.username.encode(), settings.DOCS_USERNAME.encode()
        )
        password_ok = await run_in_threadpool(
            verify_password, credentials.password, settings.DOCS_PASSWORD
        )
        if not (name_ok and password_ok):
            await record_failed_login(redis, attempt_key, attempts)
            raise denied
        await clear_login_attempts(redis, attempt_key)


router = APIRouter(
    prefix="/docs",
    include_in_schema=False,
    dependencies=[Depends(docs_enabled), Depends(require_docs_login)],
)


def _page(name: str) -> FileResponse:
    path = Path(settings.DOCS_DIR) / name
    if not path.is_file():
        raise HTTPException(status_code=404)
    return FileResponse(path, media_type="text/html")


@router.get("")
async def contract() -> FileResponse:
    return _page("index.html")


@router.get("/client-changes")
async def client_changes() -> FileResponse:
    return _page("client-changes.html")


@router.get("/swagger")
async def swagger() -> HTMLResponse:
    return HTMLResponse(SWAGGER_HTML)


@router.get("/openapi.json")
async def openapi(request: Request) -> JSONResponse:
    return JSONResponse(request.app.openapi())
