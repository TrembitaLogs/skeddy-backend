"""Tests for scripts/check_openapi_errors.py — the OpenAPI drift detector."""

import textwrap
from pathlib import Path

from scripts.check_openapi_errors import find_missing_in_source


def write(tmp_path: Path, content: str) -> Path:
    f = tmp_path / "fake_router.py"
    f.write_text(textwrap.dedent(content))
    return f


def test_finds_missing_status_code(tmp_path: Path) -> None:
    """raise HTTPException(409, 'X') without 409 in responses{} → reported."""
    src = textwrap.dedent(
        """
        from fastapi import APIRouter, HTTPException
        router = APIRouter()

        @router.post("/x", responses={401: {"description": ""}})
        async def x():
            raise HTTPException(status_code=409, detail="EMAIL_ALREADY_EXISTS")
        """
    )
    findings = find_missing_in_source(src)
    assert any(f.endpoint == "POST /x" and 409 in f.missing_statuses for f in findings), findings


def test_finds_missing_error_code_when_status_present(tmp_path: Path) -> None:
    """raise HTTPException(409, 'NEW_CODE') but responses[409] examples don't include it → reported."""
    src = textwrap.dedent(
        """
        from fastapi import APIRouter, HTTPException
        router = APIRouter()

        @router.post(
            "/x",
            responses={
                409: {"content": {"application/json": {"examples": {
                    "EMAIL_ALREADY_EXISTS": {"value": {"error": {"code": "EMAIL_ALREADY_EXISTS"}}}
                }}}},
            },
        )
        async def x():
            raise HTTPException(status_code=409, detail="PHONE_ALREADY_EXISTS")
        """
    )
    findings = find_missing_in_source(src)
    assert any(
        f.endpoint == "POST /x"
        and "PHONE_ALREADY_EXISTS" in f.missing_codes_at_status.get(409, set())
        for f in findings
    ), findings


def test_recognizes_responses_for_helper(tmp_path: Path) -> None:
    """responses_for({409: ['X']}) should be parsed as documenting (409, 'X')."""
    src = textwrap.dedent(
        """
        from fastapi import APIRouter, HTTPException
        from app.schemas.errors import responses_for
        router = APIRouter()

        @router.post("/x", responses=responses_for({409: ["EMAIL_ALREADY_EXISTS"]}))
        async def x():
            raise HTTPException(status_code=409, detail="EMAIL_ALREADY_EXISTS")
        """
    )
    findings = find_missing_in_source(src)
    assert findings == [], findings


def test_passes_when_everything_matches(monkeypatch) -> None:
    """Happy path: every raise is documented and every code is in ERROR_MESSAGES."""
    import scripts.check_openapi_errors as mod

    monkeypatch.setattr(mod, "_ERROR_MESSAGES_KEYS", {"BAD", "DUP"})
    src = textwrap.dedent(
        """
        from fastapi import APIRouter, HTTPException
        from app.schemas.errors import responses_for
        router = APIRouter()

        @router.post("/x", responses=responses_for({400: ["BAD"], 409: ["DUP"]}))
        async def x():
            raise HTTPException(status_code=400, detail="BAD")
            raise HTTPException(status_code=409, detail="DUP")
        """
    )
    findings = mod.find_missing_in_source(src)
    assert findings == [], findings


def test_ignores_dict_detail(tmp_path: Path) -> None:
    """HTTPException with dict detail (e.g. /rides/events) — checker only verifies status code."""
    src = textwrap.dedent(
        """
        from fastapi import APIRouter, HTTPException
        from app.schemas.errors import responses_for
        router = APIRouter()

        @router.post("/x", responses=responses_for({400: ["INVALID_CURSOR"]}))
        async def x():
            raise HTTPException(status_code=400, detail={"code": "INVALID_CURSOR", "message": "x"})
        """
    )
    findings = find_missing_in_source(src)
    assert findings == [], findings


def test_skips_plain_english_detail(tmp_path: Path) -> None:
    """HTTPException(503, 'Balance locked, retry later') — not an error code, skip code-level check."""
    src = textwrap.dedent(
        """
        from fastapi import APIRouter, HTTPException
        from app.schemas.errors import responses_for
        router = APIRouter()

        @router.post("/x", responses=responses_for({503: ["SERVICE_UNAVAILABLE"]}))
        async def x():
            raise HTTPException(status_code=503, detail="Balance locked, retry later")
        """
    )
    findings = find_missing_in_source(src)
    assert findings == [], findings


def test_finds_code_missing_from_error_messages(monkeypatch) -> None:
    """raise HTTPException(detail='NEW_UNKNOWN') without an ERROR_MESSAGES entry → reported."""
    import scripts.check_openapi_errors as mod

    # Patch the registry to a known set so the test is deterministic
    monkeypatch.setattr(mod, "_ERROR_MESSAGES_KEYS", {"KNOWN_CODE"})
    src = textwrap.dedent(
        """
        from fastapi import APIRouter, HTTPException
        from app.schemas.errors import responses_for
        router = APIRouter()

        @router.post("/x", responses=responses_for({400: ["NEW_UNKNOWN"]}))
        async def x():
            raise HTTPException(status_code=400, detail="NEW_UNKNOWN")
        """
    )
    findings = mod.find_missing_in_source(src)
    assert any(
        f.endpoint == "POST /x" and "NEW_UNKNOWN" in f.codes_missing_from_messages
        for f in findings
    ), findings


def test_finds_stale_code_in_responses_for(monkeypatch) -> None:
    """Code documented in responses_for() but no raise → reported as stale."""
    import scripts.check_openapi_errors as mod

    monkeypatch.setattr(mod, "_ERROR_MESSAGES_KEYS", {"REAL", "STALE"})
    src = textwrap.dedent(
        """
        from fastapi import APIRouter, HTTPException
        from app.schemas.errors import responses_for
        router = APIRouter()

        @router.post("/x", responses=responses_for({400: ["REAL", "STALE"]}))
        async def x():
            raise HTTPException(status_code=400, detail="REAL")
        """
    )
    findings = mod.find_missing_in_source(src)
    assert any(
        f.endpoint == "POST /x" and "STALE" in f.stale_codes_at_status.get(400, set())
        for f in findings
    ), findings


def test_reverse_check_picks_up_helper_function_raises(monkeypatch) -> None:
    """Code raised in a helper function (same file) doesn't count as stale."""
    import scripts.check_openapi_errors as mod

    monkeypatch.setattr(mod, "_ERROR_MESSAGES_KEYS", {"HELPER_CODE"})
    src = textwrap.dedent(
        """
        from fastapi import APIRouter, HTTPException
        from app.schemas.errors import responses_for
        router = APIRouter()

        def _helper():
            raise HTTPException(status_code=400, detail="HELPER_CODE")

        @router.post("/x", responses=responses_for({400: ["HELPER_CODE"]}))
        async def x():
            _helper()
        """
    )
    findings = mod.find_missing_in_source(src)
    assert findings == [], findings


def test_reverse_check_picks_up_dict_detail(monkeypatch) -> None:
    """raise HTTPException(detail={'code': 'X'}) counts as raised X."""
    import scripts.check_openapi_errors as mod

    monkeypatch.setattr(mod, "_ERROR_MESSAGES_KEYS", {"INVALID_CURSOR"})
    src = textwrap.dedent(
        """
        from fastapi import APIRouter, HTTPException
        from app.schemas.errors import responses_for
        router = APIRouter()

        @router.get("/x", responses=responses_for({400: ["INVALID_CURSOR"]}))
        async def x():
            raise HTTPException(status_code=400, detail={"code": "INVALID_CURSOR", "message": "x"})
        """
    )
    findings = mod.find_missing_in_source(src)
    assert findings == [], findings


def test_whitelist_codes_dont_trigger_stale_warning(monkeypatch) -> None:
    """Codes in ALLOWED_DOCUMENTED_WITHOUT_RAISE (from deps/services) pass."""
    import scripts.check_openapi_errors as mod

    monkeypatch.setattr(mod, "_ERROR_MESSAGES_KEYS", {"RATE_LIMIT_EXCEEDED"})
    src = textwrap.dedent(
        """
        from fastapi import APIRouter, HTTPException
        from app.schemas.errors import responses_for
        router = APIRouter()

        @router.get("/x", responses=responses_for({429: ["RATE_LIMIT_EXCEEDED"]}))
        async def x():
            pass
        """
    )
    findings = mod.find_missing_in_source(src)
    assert findings == [], findings


def test_get_current_user_dependency_implies_401(tmp_path: Path) -> None:
    """Handler using Depends(get_current_user) must document 401."""
    src = textwrap.dedent(
        """
        from fastapi import APIRouter, Depends
        from app.dependencies.auth import get_current_user
        router = APIRouter()

        @router.get("/x", responses={500: {"description": "x"}})
        async def x(user = Depends(get_current_user)):
            pass
        """
    )
    findings = find_missing_in_source(src)
    assert any(f.endpoint == "GET /x" and 401 in f.missing_statuses for f in findings), findings
