"""Middleware that injects standard security headers into every response."""

from starlette.middleware.base import BaseHTTPMiddleware, RequestResponseEndpoint
from starlette.requests import Request
from starlette.responses import Response

from app.config import settings

# Strict CSP for API routes (no inline scripts/styles needed)
_API_CSP = "default-src 'none'; frame-ancestors 'none'"


def _build_admin_csp() -> str:
    """Build CSP for the admin panel and the documentation pages.

    `connect-src` must include the API host so Swagger UI on /docs/swagger
    can fetch the OpenAPI schema and execute "Try it out" requests against
    the API origin (e.g. https://api.beta.skeddy.net). Without it the browser
    falls back to default-src 'self' and silently blocks cross-origin XHR.
    """
    connect_src = "'self'"
    if settings.API_BASE_URL:
        connect_src += f" {settings.API_BASE_URL}"
    return (
        "default-src 'self'; "
        f"connect-src {connect_src}; "
        "script-src 'self' 'unsafe-inline' https://cdn.jsdelivr.net; "
        "style-src 'self' 'unsafe-inline' https://cdn.jsdelivr.net; "
        "img-src 'self' data:; "
        "font-src 'self' https://cdn.jsdelivr.net; "
        "frame-ancestors 'none'"
    )


class SecurityHeadersMiddleware(BaseHTTPMiddleware):
    """Add security headers to all HTTP responses."""

    # Paths whose responses must never be cached (sensitive data / tokens).
    _NO_STORE_PREFIXES = ("/api/v1/auth", "/api/v1/credits", "/docs")

    async def dispatch(self, request: Request, call_next: RequestResponseEndpoint) -> Response:
        response = await call_next(request)

        response.headers["X-Content-Type-Options"] = "nosniff"
        response.headers["X-Frame-Options"] = "DENY"
        response.headers["Strict-Transport-Security"] = "max-age=63072000; includeSubDomains"

        if request.url.path.startswith(("/admin", "/docs")):
            # Rebuilt per-request so monkeypatched settings (in tests) take effect.
            response.headers["Content-Security-Policy"] = _build_admin_csp()
        else:
            response.headers["Content-Security-Policy"] = _API_CSP

        response.headers["Referrer-Policy"] = "strict-origin-when-cross-origin"
        response.headers["Permissions-Policy"] = "camera=(), microphone=(), geolocation=()"

        if any(request.url.path.startswith(p) for p in self._NO_STORE_PREFIXES):
            response.headers["Cache-Control"] = "no-store"

        return response
