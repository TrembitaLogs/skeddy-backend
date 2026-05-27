"""Integration test: every endpoint declares all expected error responses in OpenAPI.

Reads the generated OpenAPI schema (the same one Swagger UI consumes at
/admin/api-docs) and asserts each path declares the right status codes.
"""

import pytest

from app.main import app

# {path: {method: {expected_status_codes}}}
EXPECTED_RESPONSES: dict[str, dict[str, set[str]]] = {
    # ── auth.py — public auth flows ──────────────────────────────────────
    "/api/v1/auth/register": {
        "post": {"201", "409", "422", "429", "500"},
    },
    "/api/v1/auth/login": {
        "post": {"200", "401", "422", "429", "500"},
    },
    "/api/v1/auth/refresh": {
        "post": {"200", "401", "422", "429", "500"},
    },
    # ── auth.py — bearer-protected ───────────────────────────────────────
    "/api/v1/auth/me": {
        "get": {"200", "401", "429", "500", "503"},
    },
    "/api/v1/auth/verify-email": {
        "post": {"200", "400", "401", "409", "422", "429", "500", "503"},
    },
    "/api/v1/auth/change-email": {
        "post": {"200", "400", "401", "409", "422", "429", "500", "503"},
    },
    "/api/v1/auth/resend-verification": {
        "post": {"200", "400", "401", "429", "500", "503"},
    },
    "/api/v1/auth/change-password": {
        "post": {"200", "401", "422", "429", "500", "503"},
    },
    "/api/v1/auth/logout": {
        "post": {"200", "401", "429", "500", "503"},
    },
    "/api/v1/auth/account": {
        "delete": {"200", "401", "422", "429", "500", "503"},
    },
    # ── auth.py — public reset + search-login ────────────────────────────
    "/api/v1/auth/request-reset": {
        "post": {"200", "422", "429", "500", "503"},
    },
    "/api/v1/auth/reset-password": {
        "post": {"200", "401", "422", "429", "500", "503"},
    },
    "/api/v1/auth/search-login": {
        "post": {"200", "401", "422", "429", "500"},
    },
    # ── profile.py ───────────────────────────────────────────────────────
    "/api/v1/profile": {
        "patch": {"200", "401", "409", "422", "429", "500", "503"},
    },
    # ── filters.py ───────────────────────────────────────────────────────
    "/api/v1/filters": {
        "get": {"200", "401", "429", "500", "503"},
        "put": {"200", "401", "422", "429", "500", "503"},
    },
    # ── fcm.py ───────────────────────────────────────────────────────────
    "/api/v1/fcm/register": {
        "post": {"200", "401", "422", "429", "500", "503"},
    },
    # ── ping.py ──────────────────────────────────────────────────────────
    "/api/v1/ping": {
        "post": {"200", "401", "422", "429", "500"},
    },
    # ── rides.py ─────────────────────────────────────────────────────────
    "/api/v1/rides": {
        "post": {"201", "401", "422", "429", "500"},
    },
    "/api/v1/rides/events": {
        "get": {"200", "400", "401", "429", "500", "503"},
    },
    # ── search.py ────────────────────────────────────────────────────────
    "/api/v1/search/start": {
        "post": {"200", "400", "401", "403", "429", "500", "503"},
    },
    "/api/v1/search/stop": {
        "post": {"200", "401", "429", "500", "503"},
    },
    "/api/v1/search/status": {
        "get": {"200", "401", "429", "500", "503"},
    },
    "/api/v1/search/device-override": {
        "post": {"200", "401", "422", "429", "500"},
    },
    # ── credits.py ───────────────────────────────────────────────────────
    "/api/v1/credits/purchase": {
        "post": {"201", "400", "401", "409", "422", "429", "500", "503"},
    },
    "/api/v1/credits/restore": {
        "post": {"200", "401", "404", "409", "422", "429", "500", "503"},
    },
    # ── main.py ──────────────────────────────────────────────────────────
    "/health": {
        "get": {"200", "429", "500"},
    },
}


@pytest.fixture(scope="module")
def openapi_schema() -> dict:
    return app.openapi()


@pytest.mark.parametrize(
    ("path", "method", "expected"),
    [
        (path, method, expected)
        for path, methods in EXPECTED_RESPONSES.items()
        for method, expected in methods.items()
    ],
)
def test_endpoint_declares_all_expected_status_codes(
    openapi_schema: dict, path: str, method: str, expected: set[str]
) -> None:
    actual = set(openapi_schema["paths"][path][method]["responses"].keys())
    missing = expected - actual
    assert not missing, f"{method.upper()} {path} missing responses: {missing}"


def test_openapi_servers_reflect_api_base_url(openapi_schema: dict) -> None:
    """OpenAPI `servers` is populated from API_BASE_URL (or absent in dev).

    Without this, Swagger UI uses the docs host as the API host — i.e. requests
    from /admin/api-docs go to admin.beta.skeddy.net instead of api.beta.skeddy.net.
    """
    from app.config import settings

    if settings.API_BASE_URL:
        assert openapi_schema["servers"] == [
            {"url": settings.API_BASE_URL, "description": settings.ENVIRONMENT}
        ]
    else:
        # FastAPI omits `servers` from the schema when the list is empty.
        assert openapi_schema.get("servers") in (None, [], [{"url": "/"}])


def test_error_examples_use_envelope_shape(openapi_schema: dict) -> None:
    """At least one error response must include the {"error":{"code","message"}} envelope."""
    examples = openapi_schema["paths"]["/api/v1/auth/login"]["post"]["responses"]["401"][
        "content"
    ]["application/json"]["examples"]
    first = next(iter(examples.values()))
    assert "error" in first["value"]
    assert "code" in first["value"]["error"]
    assert "message" in first["value"]["error"]
