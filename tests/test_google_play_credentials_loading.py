import json
from pathlib import Path

import pytest

from app.services.google_play_service import _load_google_play_credentials


def test_load_credentials_from_file(tmp_path: Path):
    creds_file = tmp_path / "google_play.json"
    creds_file.write_text(json.dumps({"type": "service_account", "project_id": "test"}))

    result = _load_google_play_credentials(path=str(creds_file), json_blob=None)

    assert result == {"type": "service_account", "project_id": "test"}


def test_file_path_takes_precedence_over_json(tmp_path: Path):
    creds_file = tmp_path / "google_play.json"
    creds_file.write_text(json.dumps({"source": "file"}))

    result = _load_google_play_credentials(
        path=str(creds_file),
        json_blob='{"source":"json"}',
    )

    assert result == {"source": "file"}


def test_missing_file_raises_clear_error(tmp_path: Path):
    missing = tmp_path / "absent.json"

    with pytest.raises(FileNotFoundError, match="Google Play credentials file not found"):
        _load_google_play_credentials(path=str(missing), json_blob=None)


def test_invalid_json_raises_clear_error():
    with pytest.raises(ValueError, match="Google Play credentials JSON is invalid"):
        _load_google_play_credentials(path=None, json_blob="not-json")


def test_invalid_json_in_file_raises_clear_error(tmp_path: Path):
    creds_file = tmp_path / "google_play.json"
    creds_file.write_text("{ not valid json")

    with pytest.raises(ValueError, match="contains invalid JSON"):
        _load_google_play_credentials(path=str(creds_file), json_blob=None)
