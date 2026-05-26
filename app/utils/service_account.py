"""Generic service-account credentials loader used by Firebase, Google Play, etc."""

import json
import logging
from pathlib import Path
from typing import Any, cast

logger = logging.getLogger(__name__)


def load_service_account_credentials(
    *,
    label: str,
    path: str | None,
    json_blob: str | None,
    env_path_var: str,
    env_json_var: str,
) -> dict[str, Any]:
    """Load a service account credentials dict from file path or inline JSON.

    File path takes precedence — preferred for production (chmod 600 + Docker secrets).
    Inline JSON kept for backward compatibility with existing dev environments.

    Args:
        label: Human-readable service name for error messages (e.g. "Firebase").
        path: Filesystem path to JSON file, or None.
        json_blob: Inline JSON string, or None.
        env_path_var: Env-var name for `path` (used in "neither set" error message).
        env_json_var: Env-var name for `json_blob` (used in "neither set" error message).

    Returns:
        Parsed credentials dict.

    Raises:
        FileNotFoundError: `path` is set but the file does not exist.
        ValueError: JSON is invalid in either source, or neither source is set.
    """
    if path:
        cred_path = Path(path)
        if not cred_path.exists():
            raise FileNotFoundError(f"{label} credentials file not found: {path}")
        try:
            return cast(dict[str, Any], json.loads(cred_path.read_text()))
        except json.JSONDecodeError as e:
            raise ValueError(f"{label} credentials file {path} contains invalid JSON: {e}") from e
        except PermissionError as e:
            # File exists but is not readable by the container's non-root user.
            # Fall through to json_blob fallback so inline JSON still works.
            # Operators can fix perms without a re-deploy.
            logger.warning(
                "%s credentials file %s is not readable (%s); falling back to inline JSON if set",
                label,
                path,
                e,
            )

    if json_blob:
        try:
            return cast(dict[str, Any], json.loads(json_blob))
        except json.JSONDecodeError as e:
            raise ValueError(f"{label} credentials JSON is invalid: {e}") from e

    raise ValueError(f"Neither {env_path_var} nor {env_json_var} is set")
