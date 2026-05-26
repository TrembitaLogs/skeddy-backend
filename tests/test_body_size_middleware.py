"""Tests for RequestBodySizeMiddleware — rejects oversized request bodies."""

import pytest
from fastapi import FastAPI
from httpx import ASGITransport, AsyncClient

from app.middleware.body_size import MAX_REQUEST_BODY_SIZE, RequestBodySizeMiddleware


def _build_app() -> FastAPI:
    app = FastAPI()
    app.add_middleware(RequestBodySizeMiddleware)

    @app.post("/echo")
    async def echo(payload: dict):
        return {"ok": True}

    @app.get("/ping")
    async def ping():
        return {"ok": True}

    return app


@pytest.mark.asyncio
async def test_post_with_oversized_content_length_returns_413():
    app = _build_app()
    transport = ASGITransport(app=app)
    async with AsyncClient(transport=transport, base_url="http://test") as client:
        oversized = MAX_REQUEST_BODY_SIZE + 1
        resp = await client.post(
            "/echo",
            content=b"x" * oversized,
            headers={
                "Content-Type": "application/json",
                "Content-Length": str(oversized),
            },
        )

    assert resp.status_code == 413
    body = resp.json()
    assert body["error"]["code"] == "PAYLOAD_TOO_LARGE"


@pytest.mark.asyncio
async def test_post_with_small_body_passes_through():
    app = _build_app()
    transport = ASGITransport(app=app)
    async with AsyncClient(transport=transport, base_url="http://test") as client:
        resp = await client.post(
            "/echo",
            json={"hello": "world"},
        )

    assert resp.status_code == 200
    assert resp.json() == {"ok": True}


@pytest.mark.asyncio
async def test_get_request_is_not_affected():
    app = _build_app()
    transport = ASGITransport(app=app)
    async with AsyncClient(transport=transport, base_url="http://test") as client:
        resp = await client.get("/ping")

    assert resp.status_code == 200


@pytest.mark.asyncio
async def test_post_with_streaming_body_exceeding_limit_returns_413():
    """When Content-Length is absent (chunked), middleware must count streamed bytes."""
    app = _build_app()
    transport = ASGITransport(app=app)
    async with AsyncClient(transport=transport, base_url="http://test") as client:
        oversized = MAX_REQUEST_BODY_SIZE + 100

        async def chunks():
            yield b"x" * oversized

        resp = await client.post(
            "/echo",
            content=chunks(),
            headers={"Content-Type": "application/json"},
        )

    assert resp.status_code == 413
    body = resp.json()
    assert body["error"]["code"] == "PAYLOAD_TOO_LARGE"
