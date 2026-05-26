import json
import logging
from pathlib import Path

import pytest

from app.utils.service_account import load_service_account_credentials


def _call(**overrides):
    defaults = dict(
        label="Firebase",
        path=None,
        json_blob=None,
        env_path_var="FIREBASE_CREDENTIALS_PATH",
        env_json_var="FIREBASE_CREDENTIALS_JSON",
    )
    defaults.update(overrides)
    return load_service_account_credentials(**defaults)


def test_load_from_file(tmp_path: Path):
    creds_file = tmp_path / "sa.json"
    creds_file.write_text(json.dumps({"type": "service_account", "project_id": "test"}))

    result = _call(path=str(creds_file))

    assert result == {"type": "service_account", "project_id": "test"}


def test_file_path_takes_precedence_over_blob(tmp_path: Path):
    creds_file = tmp_path / "sa.json"
    creds_file.write_text(json.dumps({"source": "file"}))

    result = _call(path=str(creds_file), json_blob='{"source":"json"}')

    assert result == {"source": "file"}


def test_missing_file_includes_label_and_path(tmp_path: Path):
    missing = tmp_path / "absent.json"

    with pytest.raises(
        FileNotFoundError, match=r"Firebase credentials file not found:.*absent\.json"
    ):
        _call(path=str(missing))


def test_invalid_blob_includes_label():
    with pytest.raises(ValueError, match="Firebase credentials JSON is invalid"):
        _call(json_blob="not-json")


def test_invalid_file_json_includes_label_and_path(tmp_path: Path):
    creds_file = tmp_path / "sa.json"
    creds_file.write_text("{ not valid json")

    with pytest.raises(
        ValueError, match=r"Firebase credentials file .*sa\.json contains invalid JSON"
    ):
        _call(path=str(creds_file))


def test_neither_source_set_lists_both_env_vars():
    with pytest.raises(
        ValueError,
        match="Neither FIREBASE_CREDENTIALS_PATH nor FIREBASE_CREDENTIALS_JSON is set",
    ):
        _call()


def test_label_propagates_to_all_messages_for_other_services(tmp_path: Path):
    """Same helper used for Google Play — verify label substitutes correctly."""
    missing = tmp_path / "absent.json"

    with pytest.raises(FileNotFoundError, match="Google Play credentials file not found"):
        load_service_account_credentials(
            label="Google Play",
            path=str(missing),
            json_blob=None,
            env_path_var="GOOGLE_PLAY_CREDENTIALS_PATH",
            env_json_var="GOOGLE_PLAY_CREDENTIALS_JSON",
        )


def test_unreadable_file_falls_back_to_json_blob(tmp_path: Path, caplog):
    """Regression: PermissionError on credentials file should fall through to inline JSON.

    When the container runs as a non-root user and the credentials file is owned
    by the host user with mode 600, reading the file raises PermissionError.
    Instead of crashing, the helper should log a warning and try the json_blob fallback.
    """
    creds_file = tmp_path / "sa.json"
    creds_file.write_text('{"from": "file"}')
    creds_file.chmod(0o000)  # remove all permissions
    try:
        with caplog.at_level(logging.WARNING):
            result = _call(
                path=str(creds_file),
                json_blob='{"from":"blob"}',
            )
        assert result == {"from": "blob"}
        assert any("not readable" in r.message for r in caplog.records)
    finally:
        creds_file.chmod(0o644)  # restore so tmp_path cleanup works


def test_unreadable_file_no_blob_raises_value_error(tmp_path: Path):
    """When the file is unreadable and no blob fallback, raise a clear ValueError."""
    creds_file = tmp_path / "sa.json"
    creds_file.write_text('{"from": "file"}')
    creds_file.chmod(0o000)
    try:
        with pytest.raises(ValueError, match="Neither FIREBASE_CREDENTIALS_PATH"):
            _call(path=str(creds_file), json_blob=None)
    finally:
        creds_file.chmod(0o644)
