"""Unit tests for app/schemas/errors.py — the OpenAPI response builders."""

from app.schemas.errors import (
    ERROR_DESCRIPTIONS,
    ERROR_MESSAGES,
    ErrorDetail,
    ErrorResponse,
    ValidationErrorResponse,
    build_error_response,
    responses_for,
)


def test_error_response_shape_matches_handler_output():
    """ErrorResponse must serialize to {"error": {"code": "...", "message": "..."}}."""
    resp = ErrorResponse(error=ErrorDetail(code="X", message="Y"))
    assert resp.model_dump() == {"error": {"code": "X", "message": "Y"}}


def test_validation_error_response_includes_details():
    """ValidationErrorResponse mirrors validation_exception_handler output."""
    data = ValidationErrorResponse.model_validate(
        {
            "error": {
                "code": "VALIDATION_ERROR",
                "message": "Invalid request data",
                "details": [{"field": "body.email", "message": "value is not a valid email"}],
            }
        }
    )
    assert data.error.code == "VALIDATION_ERROR"
    assert data.error.details[0].field == "body.email"


def test_build_error_response_single_code():
    """One code per status: builds a single example."""
    spec = build_error_response(["EMAIL_UNCHANGED"])
    assert spec["model"] is ErrorResponse
    examples = spec["content"]["application/json"]["examples"]
    assert "EMAIL_UNCHANGED" in examples
    assert examples["EMAIL_UNCHANGED"]["value"]["error"]["code"] == "EMAIL_UNCHANGED"


def test_build_error_response_multiple_codes():
    """Multiple codes per status: each gets its own named example."""
    spec = build_error_response(
        ["INVALID_CREDENTIALS", "INVALID_OR_EXPIRED_TOKEN", "TOKEN_REVOKED"]
    )
    examples = spec["content"]["application/json"]["examples"]
    assert set(examples) == {"INVALID_CREDENTIALS", "INVALID_OR_EXPIRED_TOKEN", "TOKEN_REVOKED"}
    assert examples["TOKEN_REVOKED"]["value"]["error"]["code"] == "TOKEN_REVOKED"


def test_responses_for_assembles_status_map():
    """responses_for builds a {status_code: spec} dict ready for FastAPI."""
    resp = responses_for(
        {
            400: ["EMAIL_UNCHANGED"],
            401: ["INVALID_CREDENTIALS", "INVALID_OR_EXPIRED_TOKEN"],
            429: ["RATE_LIMIT_EXCEEDED"],
        }
    )
    assert set(resp) == {400, 401, 429}
    assert "INVALID_CREDENTIALS" in resp[401]["content"]["application/json"]["examples"]


def test_responses_for_uses_validation_model_for_422():
    """422 must use ValidationErrorResponse, not the plain ErrorResponse."""
    resp = responses_for({422: ["VALIDATION_ERROR"]})
    assert resp[422]["model"] is ValidationErrorResponse


def test_error_descriptions_covers_all_known_codes():
    """Every code raised in the codebase must have a human-readable description."""
    must_have = [
        "INVALID_CREDENTIALS",
        "EMAIL_ALREADY_EXISTS",
        "PHONE_ALREADY_EXISTS",
        "INVALID_OR_EXPIRED_TOKEN",
        "TOKEN_REVOKED",
        "USER_NOT_FOUND",
        "INVALID_DEVICE_TOKEN",
        "DEVICE_TOKEN_EXPIRED",
        "RATE_LIMIT_EXCEEDED",
        "ACCOUNT_LOCKED",
        "VALIDATION_ERROR",
        "EMAIL_UNCHANGED",
        "EMAIL_NOT_VERIFIED",
        "INSUFFICIENT_CREDITS",
        "NO_PAIRED_DEVICE",
        "INVALID_CURSOR",
        "INVALID_SINCE",
        "INVALID_REFRESH_TOKEN",
        "REFRESH_TOKEN_EXPIRED",
        "INVALID_CURRENT_PASSWORD",
        "INVALID_RESET_CODE",
        "INVALID_VERIFICATION_CODE",
        "ALREADY_VERIFIED",
        "TOO_MANY_ATTEMPTS",
        "INVALID_TOKEN_PAYLOAD",
        "UNKNOWN_PRODUCT",
        "INVALID_PURCHASE_TOKEN",
        "ORDER_STATE_CONFLICT",
        "ALREADY_RESTORED",
        "NO_MATCH",
        "INVALID_TIMEZONE",
        "INVALID_TIME_FORMAT",
        "SERVICE_UNAVAILABLE",
        "INTERNAL_ERROR",
    ]
    missing = [c for c in must_have if c not in ERROR_DESCRIPTIONS]
    assert not missing, f"Missing descriptions for: {missing}"


def test_error_messages_and_descriptions_share_same_keys():
    """ERROR_MESSAGES (server output) and ERROR_DESCRIPTIONS (docs) must stay aligned.

    Otherwise a Swagger example might reference a code with no real server
    message, or a server can return a code that has no docs.
    """
    msg_keys = set(ERROR_MESSAGES)
    desc_keys = set(ERROR_DESCRIPTIONS)
    assert msg_keys == desc_keys, (
        f"in messages but not descriptions: {msg_keys - desc_keys}; "
        f"in descriptions but not messages: {desc_keys - msg_keys}"
    )


def test_example_message_matches_real_server_output():
    """build_error_response value.message must equal ERROR_MESSAGES[code].

    This is the key invariant: what Swagger UI shows in 'Example Value' must
    be the exact string the server returns. Otherwise frontends are misled.
    """
    spec = build_error_response(["INVALID_CREDENTIALS", "EMAIL_ALREADY_EXISTS"])
    examples = spec["content"]["application/json"]["examples"]
    for code in ["INVALID_CREDENTIALS", "EMAIL_ALREADY_EXISTS"]:
        assert examples[code]["value"]["error"]["message"] == ERROR_MESSAGES[code], (
            f"{code} example mismatch with ERROR_MESSAGES"
        )


def test_re_export_compatibility_via_error_handler():
    """app.middleware.error_handler still exports ERROR_MESSAGES for back-compat."""
    from app.middleware.error_handler import ERROR_MESSAGES as RE_EXPORT

    assert RE_EXPORT is ERROR_MESSAGES
