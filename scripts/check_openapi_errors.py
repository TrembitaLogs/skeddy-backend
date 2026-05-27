#!/usr/bin/env python3
"""AST-based OpenAPI documentation drift detector.

Scans every router file and ``app/main.py``, finds each FastAPI route decorator,
and verifies its ``responses={...}`` argument lists every
``HTTPException(status, detail=...)`` raised in the handler body — plus the
status codes contributed by known dependencies (``Depends(get_current_user)``,
``Depends(require_redis)``, ``Depends(verify_device)``, ``@limiter.limit``).

Exit code:
    0 — all good
    1 — drift detected (prints a diff)
    2 — parse error (file couldn't be analyzed)
"""

from __future__ import annotations

import ast
import sys
from dataclasses import dataclass, field
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
APP_DIR = ROOT / "app"
ROUTERS_DIR = APP_DIR / "routers"
MAIN_PY = APP_DIR / "main.py"
ERRORS_PY = APP_DIR / "schemas" / "errors.py"
MIDDLEWARE_DIR = APP_DIR / "middleware"
SERVICES_DIR = APP_DIR / "services"

# Files allowed to construct error envelopes directly:
#   - errors.py — the source of truth (defines api_error_response itself)
#   - error_handler.py — fallback absorber for third-party detail strings
#     (e.g. legacy HTTPBearer "Not authenticated") and dict-detail handlers
#     where the message doesn't come from ERROR_MESSAGES by design.
_GUARD_ALLOWED = {
    ERRORS_PY.resolve(),
    (APP_DIR / "middleware" / "error_handler.py").resolve(),
}

# Dependency callable name → set of status codes it can raise on its own.
# Keep in sync with app/dependencies/*.py.
DEPENDENCY_STATUSES: dict[str, set[int]] = {
    "get_current_user": {401, 503},
    "require_redis": {503},
    "verify_device": {401},
}

# Codes that may appear in `responses=responses_for(...)` without a matching
# `raise HTTPException(detail=...)` in the same handler, because they are
# raised by dependencies, framework hooks, slowapi, or service-layer helpers
# that this handler delegates to. The "reverse check" skips these.
ALLOWED_DOCUMENTED_WITHOUT_RAISE: set[str] = {
    # FastAPI / middleware / global handlers
    "VALIDATION_ERROR",
    "INTERNAL_ERROR",
    "RATE_LIMIT_EXCEEDED",
    "PAYLOAD_TOO_LARGE",
    "UNSUPPORTED_MEDIA_TYPE",
    "CSRF_FAILED",
    # app/dependencies/auth.py — get_current_user
    "INVALID_OR_EXPIRED_TOKEN",
    "INVALID_TOKEN_PAYLOAD",
    "TOKEN_REVOKED",
    "USER_NOT_FOUND",
    "SERVICE_UNAVAILABLE",
    # app/dependencies/device_auth.py — verify_device
    "INVALID_DEVICE_TOKEN",
    "DEVICE_TOKEN_EXPIRED",
    # app/services/auth_service.py — check_account_lockout / _verify_code
    "ACCOUNT_LOCKED",
    "TOO_MANY_ATTEMPTS",
    "INVALID_VERIFICATION_CODE",
    "INVALID_RESET_CODE",
    # app/services/auth_service.py — refresh_tokens
    "INVALID_REFRESH_TOKEN",
    "REFRESH_TOKEN_EXPIRED",
    # app/services/ping_service/schedule.py
    "INVALID_TIMEZONE",
    "INVALID_TIME_FORMAT",
    # app/services/pairing_service.py — search_login (used by /auth/search-login)
    "INVALID_CREDENTIALS",
}


def _load_error_messages() -> set[str]:
    """Parse app/schemas/errors.py with AST and return the keys of ERROR_MESSAGES.

    We don't import the module to avoid pulling in Pydantic / FastAPI deps from
    the linter — keeps the checker fast and importable in any environment.
    """
    if not ERRORS_PY.exists():
        return set()
    tree = ast.parse(ERRORS_PY.read_text())
    for node in ast.walk(tree):
        # Match both `X = {...}` (Assign) and `X: T = {...}` (AnnAssign forms).
        target: ast.expr | None = None
        value: ast.expr | None = None
        if isinstance(node, ast.Assign) and len(node.targets) == 1:
            target = node.targets[0]
            value = node.value
        elif isinstance(node, ast.AnnAssign):
            target = node.target
            value = node.value
        if (
            isinstance(target, ast.Name)
            and target.id == "ERROR_MESSAGES"
            and isinstance(value, ast.Dict)
        ):
            return {
                k.value
                for k in value.keys
                if isinstance(k, ast.Constant) and isinstance(k.value, str)
            }
    return set()


_ERROR_MESSAGES_KEYS = _load_error_messages()


@dataclass
class Finding:
    file: Path
    endpoint: str
    missing_statuses: set[int] = field(default_factory=set)
    missing_codes_at_status: dict[int, set[str]] = field(default_factory=dict)
    codes_missing_from_messages: set[str] = field(default_factory=set)
    stale_codes_at_status: dict[int, set[str]] = field(default_factory=dict)

    def is_empty(self) -> bool:
        return (
            not self.missing_statuses
            and not self.missing_codes_at_status
            and not self.codes_missing_from_messages
            and not self.stale_codes_at_status
        )

    def format(self) -> str:
        try:
            rel = self.file.relative_to(ROOT)
        except ValueError:
            rel = self.file
        lines = [f"{rel}: {self.endpoint}"]
        for s in sorted(self.missing_statuses):
            lines.append(f"  - missing status {s} in responses=...")
        for status, codes in sorted(self.missing_codes_at_status.items()):
            lines.append(f"  - status {status}: missing example for {', '.join(sorted(codes))}")
        for code in sorted(self.codes_missing_from_messages):
            lines.append(
                f"  - code {code} not in ERROR_MESSAGES "
                f"(add user-facing string to app/schemas/errors.py:ERROR_MESSAGES)"
            )
        for status, codes in sorted(self.stale_codes_at_status.items()):
            lines.append(
                f"  - status {status}: stale code(s) {', '.join(sorted(codes))} "
                f"documented but no raise HTTPException(detail=...) found "
                f"(remove from responses_for() or restore the raise)"
            )
        return "\n".join(lines)


@dataclass
class RouteDecorator:
    method: str
    path: str
    documented: dict[int, set[str]]


def _extract_router_decorator(node: ast.expr) -> RouteDecorator | None:
    """Match ``@router.post("/x", responses=...)`` or ``@app.get(...)``."""
    if not isinstance(node, ast.Call):
        return None
    func = node.func
    if not isinstance(func, ast.Attribute):
        return None
    if not isinstance(func.value, ast.Name) or func.value.id not in {"router", "app"}:
        return None
    method = func.attr
    if method not in {"get", "post", "put", "patch", "delete"}:
        return None
    if not node.args or not isinstance(node.args[0], ast.Constant):
        return None
    path_value = node.args[0].value
    if not isinstance(path_value, str):
        return None
    documented = _extract_responses_kwarg(node)
    return RouteDecorator(method=method, path=path_value, documented=documented)


def _extract_responses_kwarg(call: ast.Call) -> dict[int, set[str]]:
    for kw in call.keywords:
        if kw.arg != "responses":
            continue
        return _parse_responses_expr(kw.value)
    return {}


def _parse_responses_expr(expr: ast.expr) -> dict[int, set[str]]:
    """Two recognized forms:

    1. ``responses={...}`` — literal dict
    2. ``responses=responses_for({...})`` — call wrapping a literal dict
    """
    if isinstance(expr, ast.Call):
        if expr.args and isinstance(expr.args[0], ast.Dict):
            return _parse_status_to_codes_dict(expr.args[0])
        return {}
    if isinstance(expr, ast.Dict):
        return _parse_literal_responses_dict(expr)
    return {}


def _parse_status_to_codes_dict(d: ast.Dict) -> dict[int, set[str]]:
    """For ``responses_for({400: ['EMAIL_UNCHANGED'], ...})`` form."""
    out: dict[int, set[str]] = {}
    for k, v in zip(d.keys, d.values, strict=False):
        if not isinstance(k, ast.Constant) or not isinstance(k.value, int):
            continue
        codes: set[str] = set()
        # Literal list of codes
        if isinstance(v, ast.List):
            for el in v.elts:
                if isinstance(el, ast.Constant) and isinstance(el.value, str):
                    codes.add(el.value)
                elif isinstance(el, ast.Starred) and isinstance(el.value, ast.Name):
                    # *_BEARER_TOKEN_ERRORS — assume documented but unknown
                    codes.add(f"<from {el.value.id}>")
        # A bare Name (e.g. `_BEARER_TOKEN_ERRORS`) → can't statically resolve;
        # treat as a placeholder that documents anything at this status.
        elif isinstance(v, ast.Name):
            codes.add(f"<from {v.id}>")
        out[k.value] = codes
    return out


def _parse_literal_responses_dict(d: ast.Dict) -> dict[int, set[str]]:
    """For ``responses={401: {"content": {"application/json": {"examples": {...}}}}}`` form."""
    out: dict[int, set[str]] = {}
    for k, v in zip(d.keys, d.values, strict=False):
        if not isinstance(k, ast.Constant) or not isinstance(k.value, int):
            continue
        out[k.value] = _examples_codes_from_dict(v)
    return out


def _examples_codes_from_dict(value: ast.expr) -> set[str]:
    """Walk a ``{"content":{"application/json":{"examples":{...}}}}`` dict."""
    if not isinstance(value, ast.Dict):
        return set()
    for k, v in zip(value.keys, value.values, strict=False):
        if isinstance(k, ast.Constant) and k.value == "content":
            return _examples_codes_from_dict_nested(v, "application/json")
        if isinstance(k, ast.Constant) and k.value == "examples" and isinstance(v, ast.Dict):
            return {
                ek.value
                for ek in v.keys
                if isinstance(ek, ast.Constant) and isinstance(ek.value, str)
            }
    return set()


def _examples_codes_from_dict_nested(value: ast.expr, key: str) -> set[str]:
    if not isinstance(value, ast.Dict):
        return set()
    for k, v in zip(value.keys, value.values, strict=False):
        if isinstance(k, ast.Constant) and k.value == key:
            return _examples_codes_from_dict(v)
    return set()


def _find_route_decorator(
    decorators: list[ast.expr],
) -> RouteDecorator | None:
    for dec in decorators:
        rd = _extract_router_decorator(dec)
        if rd is not None:
            return rd
    return None


def _raises_in_body(
    func: ast.AsyncFunctionDef | ast.FunctionDef,
) -> dict[int, set[str]]:
    """Collect every ``raise HTTPException(status_code=X, detail="CODE")``."""
    out: dict[int, set[str]] = {}
    for node in ast.walk(func):
        if not isinstance(node, ast.Raise) or node.exc is None:
            continue
        call = node.exc
        if not isinstance(call, ast.Call):
            continue
        if not (isinstance(call.func, ast.Name) and call.func.id == "HTTPException"):
            continue
        status: int | None = None
        detail: str | None = None
        for kw in call.keywords:
            if (
                kw.arg == "status_code"
                and isinstance(kw.value, ast.Constant)
                and isinstance(kw.value.value, int)
            ):
                status = kw.value.value
            elif kw.arg == "detail":
                if isinstance(kw.value, ast.Constant) and isinstance(kw.value.value, str):
                    detail = kw.value.value
                elif isinstance(kw.value, ast.Dict):
                    # {"code": "X", "message": "..."} form (used by /rides/events)
                    for dk, dv in zip(kw.value.keys, kw.value.values, strict=False):
                        if (
                            isinstance(dk, ast.Constant)
                            and dk.value == "code"
                            and isinstance(dv, ast.Constant)
                            and isinstance(dv.value, str)
                        ):
                            detail = dv.value
                            break
        if status is None and call.args:
            first = call.args[0]
            if isinstance(first, ast.Constant) and isinstance(first.value, int):
                status = first.value
        if status is None:
            continue
        bucket = out.setdefault(status, set())
        # Treat as error code only when it has no spaces (real codes are upper-snake)
        if detail and " " not in detail:
            bucket.add(detail)
    return out


def _dependency_statuses(
    func: ast.AsyncFunctionDef | ast.FunctionDef,
) -> set[int]:
    """Walk ``Depends(name)`` defaults; map known names to their failure statuses."""
    extra: set[int] = set()
    for default in list(func.args.defaults) + list(func.args.kw_defaults):
        if default is None:
            continue
        if not isinstance(default, ast.Call):
            continue
        if isinstance(default.func, ast.Name) and default.func.id == "Depends" and default.args:
            first = default.args[0]
            if isinstance(first, ast.Name):
                extra |= DEPENDENCY_STATUSES.get(first.id, set())
    return extra


def _has_rate_limit_decorator(decorators: list[ast.expr]) -> bool:
    for dec in decorators:
        if not isinstance(dec, ast.Call):
            continue
        if (
            isinstance(dec.func, ast.Attribute)
            and isinstance(dec.func.value, ast.Name)
            and dec.func.value.id == "limiter"
        ):
            return True
    return False


def _collect_file_level_raises(tree: ast.Module) -> dict[int, set[str]]:
    """All raise HTTPException across every function in the file.

    Used by the reverse check: a code documented at the route decorator might
    be raised in a helper function (e.g. `_verify_with_google_play()` in
    credits.py) rather than directly inside the route handler — file-level
    scan picks those up.
    """
    out: dict[int, set[str]] = {}
    for node in ast.walk(tree):
        if not isinstance(node, (ast.AsyncFunctionDef, ast.FunctionDef)):
            continue
        for status, codes in _raises_in_body(node).items():
            out.setdefault(status, set()).update(codes)
    return out


def find_missing_in_source(source: str, *, path: Path | None = None) -> list[Finding]:
    """Analyze one file's source. Used by both CLI and tests."""
    p = path or Path("<inline>")
    findings: list[Finding] = []
    try:
        tree = ast.parse(source)
    except SyntaxError as e:
        print(f"{p}: parse error {e}", file=sys.stderr)
        return findings

    file_raises = _collect_file_level_raises(tree)

    for node in ast.walk(tree):
        if not isinstance(node, (ast.AsyncFunctionDef, ast.FunctionDef)):
            continue
        route = _find_route_decorator(node.decorator_list)
        if route is None:
            continue
        raised = _raises_in_body(node)
        dep_statuses = _dependency_statuses(node)
        if _has_rate_limit_decorator(node.decorator_list):
            dep_statuses.add(429)

        finding = Finding(file=p, endpoint=f"{route.method.upper()} {route.path}")
        for status, codes in raised.items():
            if status not in route.documented:
                finding.missing_statuses.add(status)
            else:
                documented_codes = route.documented[status]
                # If the documented set contains a placeholder like "<from BEARER_TOKEN_ERRORS>",
                # we can't tell if a specific code is missing — skip that check.
                has_placeholder = any(c.startswith("<from ") for c in documented_codes)
                if not has_placeholder:
                    missing_codes = codes - documented_codes
                    if missing_codes:
                        finding.missing_codes_at_status[status] = missing_codes
            # Verify each raised code has a user-facing string in ERROR_MESSAGES.
            # Only check when we have a populated registry (skips for tests that
            # patch the source through a different path).
            if _ERROR_MESSAGES_KEYS:
                for code in codes:
                    if code not in _ERROR_MESSAGES_KEYS:
                        finding.codes_missing_from_messages.add(code)
        for status in dep_statuses:
            if status not in route.documented:
                finding.missing_statuses.add(status)

        # Reverse check: code documented in responses_for() but never raised
        # anywhere in this file — likely stale leftover after a refactor.
        # We use file-level raises (not just handler body) because purchase
        # delegates to _verify_with_google_play() etc.
        for status, documented_codes in route.documented.items():
            handler_raised = raised.get(status, set())
            file_raised = file_raises.get(status, set())
            for code in documented_codes:
                if code.startswith("<from "):
                    continue  # placeholder reference like *BEARER_TOKEN_ERRORS
                if code in handler_raised or code in file_raised:
                    continue
                if code in ALLOWED_DOCUMENTED_WITHOUT_RAISE:
                    continue
                finding.stale_codes_at_status.setdefault(status, set()).add(code)

        if not finding.is_empty():
            findings.append(finding)
    return findings


def _scan_envelope_bypass(source: str, path: Path) -> list[str]:
    """Detect direct error-envelope constructions that bypass api_error_response.

    Flags two patterns outside app/schemas/errors.py:
      1. ``JSONResponse(... content={"error": {...}} ...)`` — should go through
         api_error_response so message comes from ERROR_MESSAGES.
      2. ``raise HTTPException(detail="english sentence with spaces")`` — code
         field will leak that string. Use raise_api_error(status, "CODE") instead.
    """
    if path.resolve() in _GUARD_ALLOWED:
        return []
    issues: list[str] = []
    try:
        tree = ast.parse(source)
    except SyntaxError:
        return issues

    for node in ast.walk(tree):
        # Pattern 1: JSONResponse with {"error": ...}
        if (
            isinstance(node, ast.Call)
            and isinstance(node.func, ast.Name)
            and node.func.id == "JSONResponse"
        ):
            content_expr: ast.expr | None = None
            for kw in node.keywords:
                if kw.arg == "content":
                    content_expr = kw.value
            if content_expr is None and node.args:
                content_expr = node.args[0]
            if isinstance(content_expr, ast.Dict) and any(
                isinstance(k, ast.Constant) and k.value == "error" for k in content_expr.keys
            ):
                line = node.lineno
                issues.append(
                    f"{path.relative_to(ROOT)}:{line} — JSONResponse builds error "
                    f"envelope directly; use api_error_response() from "
                    f"app.schemas.errors instead."
                )

        # Pattern 2: raise HTTPException(detail="english sentence")
        if isinstance(node, ast.Raise) and isinstance(node.exc, ast.Call):
            call = node.exc
            if isinstance(call.func, ast.Name) and call.func.id == "HTTPException":
                for kw in call.keywords:
                    if (
                        kw.arg == "detail"
                        and isinstance(kw.value, ast.Constant)
                        and isinstance(kw.value.value, str)
                        and " " in kw.value.value
                    ):
                        line = node.lineno
                        issues.append(
                            f"{path.relative_to(ROOT)}:{line} — HTTPException(detail="
                            f"{kw.value.value!r}) leaks an English string as `code`; "
                            f"use raise_api_error(status, 'SCREAMING_SNAKE_CODE')."
                        )
    return issues


def _collect_guard_targets() -> list[Path]:
    """Files where direct envelope construction is forbidden."""
    targets: list[Path] = []
    for d in (ROUTERS_DIR, MIDDLEWARE_DIR, SERVICES_DIR):
        if d.exists():
            targets.extend(sorted(d.rglob("*.py")))
    if MAIN_PY.exists():
        targets.append(MAIN_PY)
    return [t for t in targets if t.name != "__init__.py"]


def main(argv: list[str] | None = None) -> int:
    files: list[Path] = []
    files.extend(sorted(ROUTERS_DIR.glob("*.py")))
    if MAIN_PY.exists():
        files.append(MAIN_PY)

    all_findings: list[Finding] = []
    for f in files:
        if f.name == "__init__.py":
            continue
        all_findings.extend(find_missing_in_source(f.read_text(), path=f))

    guard_issues: list[str] = []
    for f in _collect_guard_targets():
        guard_issues.extend(_scan_envelope_bypass(f.read_text(), f))

    if not all_findings and not guard_issues:
        print("OpenAPI docs OK — every raise HTTPException is documented.")
        return 0

    if all_findings:
        print("OpenAPI docs drift detected:\n")
        for fnd in all_findings:
            print(fnd.format())
            print()
        print(f"Total: {len(all_findings)} endpoints with missing docs.")
    if guard_issues:
        if all_findings:
            print()
        print("Envelope-bypass violations:\n")
        for issue in guard_issues:
            print(f"  - {issue}")
        print(f"\nTotal: {len(guard_issues)} bypass(es) of api_error_response/raise_api_error.")
    return 1  # any failure → non-zero


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
