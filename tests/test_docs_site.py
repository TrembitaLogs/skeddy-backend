"""Client documentation on /docs: own login, closed by default."""

import asyncio
import re

import bcrypt
import pytest
from redis.exceptions import RedisError

from app.config import settings
from app.routers import docs

PASSWORD = "docs-test-password"
AUTH = ("docs", PASSWORD)
PAGES = ["/docs", "/docs/client-changes", "/docs/swagger", "/docs/openapi.json"]


@pytest.fixture
def docs_on(monkeypatch, tmp_path):
    hashed = bcrypt.hashpw(PASSWORD.encode(), bcrypt.gensalt(4)).decode()
    monkeypatch.setattr(settings, "DOCS_PASSWORD", hashed)
    monkeypatch.setattr(settings, "DOCS_DIR", str(tmp_path))
    monkeypatch.setattr(docs, "_login_check", asyncio.Lock())  # each test has its own loop
    (tmp_path / "index.html").write_text("<h1>Contract</h1>")
    (tmp_path / "client-changes.html").write_text("<h1>Changes</h1>")
    return tmp_path


@pytest.mark.parametrize("path", [*PAGES, "/redoc", "/openapi.json"])
async def test_off_without_a_password(app_client, path):
    assert (await app_client.get(path, auth=AUTH)).status_code == 404


@pytest.mark.parametrize("path", PAGES)
async def test_every_page_needs_the_login(app_client, docs_on, path):
    resp = await app_client.get(path)
    assert resp.status_code == 401
    assert resp.headers["WWW-Authenticate"].startswith("Basic ")

    for wrong in [("docs", "wrong"), ("admin", PASSWORD), ("d\u00f6cs", PASSWORD)]:
        assert (await app_client.get(path, auth=wrong)).status_code == 401


async def test_pages_open_with_the_login(app_client, docs_on):
    assert "Contract" in (await app_client.get("/docs", auth=AUTH)).text
    assert "Changes" in (await app_client.get("/docs/client-changes", auth=AUTH)).text
    schema = await app_client.get("/docs/openapi.json", auth=AUTH)
    assert "/api/v1/ping" in schema.json()["paths"]
    assert not any(p.startswith("/docs") for p in schema.json()["paths"])
    assert schema.headers["Cache-Control"] == "no-store"


async def test_missing_file_is_404(app_client, docs_on):
    (docs_on / "index.html").unlink()
    assert (await app_client.get("/docs", auth=AUTH)).status_code == 404


async def test_guessing_is_locked_and_success_clears_the_counter(app_client, docs_on):
    for _ in range(4):
        await app_client.get("/docs", auth=("docs", "wrong"))
    assert (await app_client.get("/docs", auth=AUTH)).status_code == 200
    for _ in range(5):
        assert (await app_client.get("/docs", auth=("docs", "wrong"))).status_code == 401
    assert (await app_client.get("/docs", auth=AUTH)).status_code == 429


async def test_pages_opened_together_do_not_lock_a_correct_login(app_client, docs_on):
    pages = await asyncio.gather(*(app_client.get("/docs", auth=AUTH) for _ in range(12)))
    assert [p.status_code for p in pages] == [200] * 12


async def test_guesses_sent_together_are_still_limited(app_client, docs_on):
    wrong = ("docs", "wrong")
    pages = await asyncio.gather(*(app_client.get("/docs", auth=wrong) for _ in range(12)))
    assert sorted(p.status_code for p in pages) == [401] * 5 + [429] * 7


async def test_closed_without_redis(app_client, docs_on, fake_redis, monkeypatch):
    async def broken(*args, **kwargs):
        raise RedisError("down")

    monkeypatch.setattr(fake_redis, "incr", broken)
    assert (await app_client.get("/docs", auth=AUTH)).status_code == 503


async def test_swagger_assets_are_pinned_with_sri(app_client, docs_on):
    resp = await app_client.get("/docs/swagger", auth=AUTH)
    assert "https://cdn.jsdelivr.net" in resp.headers["Content-Security-Policy"]
    tags = re.findall(r"<(?:script|link)\b[^>]*cdn\.jsdelivr\.net[^>]*>", resp.text)

    assert len(tags) == 2
    for tag in tags:
        assert re.search(r"swagger-ui-dist@\d+\.\d+\.\d+/", tag), tag
        assert re.search(r'integrity="sha(256|384|512)-[A-Za-z0-9+/=]+"', tag), tag
        assert 'crossorigin="anonymous"' in tag, tag


async def test_admin_panel_has_no_docs_page(admin_client):
    assert (await admin_client.client.get("/admin/api-docs")).status_code == 404
    assert "API Docs" not in (await admin_client.client.get("/admin/")).text
