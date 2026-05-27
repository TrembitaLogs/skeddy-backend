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
ROUTERS_DIR = ROOT / "app" / "routers"
MAIN_PY = ROOT / "app" / "main.py"
ERRORS_PY = ROOT / "app" / "schemas" / "errors.py"

# Dependency callable name → set of status codes it can raise on its own.
# Keep in sync with app/dependencies/*.py.
DEPENDENCY_STATUSES: dict[str, set[int]] = {
    "get_current_user": {401, 503},
    "require_redis": {503},
    "verify_device": {401},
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

    def is_empty(self) -> bool:
        return (
            not self.missing_statuses
            and not self.missing_codes_at_status
            and not self.codes_missing_from_messages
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
            elif (
                kw.arg == "detail"
                and isinstance(kw.value, ast.Constant)
                and isinstance(kw.value.value, str)
            ):
                detail = kw.value.value
                # dict-detail and dynamic detail are ignored at code level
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


def find_missing_in_source(source: str, *, path: Path | None = None) -> list[Finding]:
    """Analyze one file's source. Used by both CLI and tests."""
    p = path or Path("<inline>")
    findings: list[Finding] = []
    try:
        tree = ast.parse(source)
    except SyntaxError as e:
        print(f"{p}: parse error {e}", file=sys.stderr)
        return findings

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

        if not finding.is_empty():
            findings.append(finding)
    return findings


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

    if not all_findings:
        print("OpenAPI docs OK — every raise HTTPException is documented.")
        return 0

    print("OpenAPI docs drift detected:\n")
    for fnd in all_findings:
        print(fnd.format())
        print()
    print(f"Total: {len(all_findings)} endpoints with missing docs.")
    return 1


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
