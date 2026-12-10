from unittest.mock import patch

import sentry_sdk

from app.main import init_sentry


class TestSentryIntegration:
    """Tests for Sentry SDK initialization logic (app.main.init_sentry)."""

    def teardown_method(self):
        """Reset Sentry after each test to avoid leaking state."""
        sentry_sdk.init(dsn="")

    @patch("app.main.sentry_sdk.init")
    def test_sentry_not_initialized_when_dsn_empty(self, mock_init):
        """sentry_sdk.init() should NOT be called when SENTRY_DSN is empty."""
        with patch("app.main.settings") as mock_settings:
            mock_settings.SENTRY_DSN = ""
            assert init_sentry() is False
        mock_init.assert_not_called()

    @patch("app.main.sentry_sdk.init")
    def test_sentry_initialized_with_full_config(self, mock_init):
        """init_sentry() forwards env, release, traces_sample_rate and disables PII."""
        with patch("app.main.settings") as mock_settings:
            mock_settings.SENTRY_DSN = "https://examplePublicKey@o0.ingest.sentry.io/0"
            mock_settings.ENVIRONMENT = "production"
            mock_settings.APP_VERSION = "0.1.41"
            mock_settings.SENTRY_TRACES_SAMPLE_RATE = 0.2
            assert init_sentry() is True

        mock_init.assert_called_once()
        kwargs = mock_init.call_args.kwargs
        assert kwargs["dsn"] == "https://examplePublicKey@o0.ingest.sentry.io/0"
        assert kwargs["environment"] == "production"
        assert kwargs["release"] == "0.1.41"
        assert kwargs["traces_sample_rate"] == 0.2
        assert kwargs["send_default_pii"] is False
        assert len(kwargs["integrations"]) == 1

    @patch("app.main.sentry_sdk.init")
    def test_sentry_release_is_none_for_dev_version(self, mock_init):
        """When APP_VERSION == 'dev', release should be None to avoid polluting Sentry releases."""
        with patch("app.main.settings") as mock_settings:
            mock_settings.SENTRY_DSN = "https://examplePublicKey@o0.ingest.sentry.io/0"
            mock_settings.ENVIRONMENT = "dev"
            mock_settings.APP_VERSION = "dev"
            mock_settings.SENTRY_TRACES_SAMPLE_RATE = 0.0
            init_sentry()

        assert mock_init.call_args.kwargs["release"] is None


async def test_sentry_events_do_not_carry_request_secrets():
    """Error and transaction events must not contain passwords, tokens or secret headers.

    Runs the real init_sentry() with a local in-memory transport (no network) and
    raises inside an endpoint that received credentials in the body and headers.
    """
    import json

    from fastapi import FastAPI, Request
    from fastapi.responses import JSONResponse
    from httpx import ASGITransport, AsyncClient
    from pydantic import BaseModel

    events: list[dict] = []

    class CaptureTransport(sentry_sdk.transport.Transport):
        def capture_envelope(self, envelope):
            for item in envelope.items:
                if item.type in ("event", "transaction"):
                    events.append(item.payload.json)

    real_init = sentry_sdk.init

    def init_with_capture(**kwargs):
        return real_init(**kwargs, transport=CaptureTransport)

    try:
        with (
            patch("app.main.sentry_sdk.init", side_effect=init_with_capture),
            patch("app.main.settings") as mock_settings,
        ):
            mock_settings.SENTRY_DSN = "https://examplePublicKey@o0.ingest.sentry.io/0"
            mock_settings.ENVIRONMENT = "test"
            mock_settings.APP_VERSION = "dev"
            mock_settings.SENTRY_TRACES_SAMPLE_RATE = 1.0
            assert init_sentry() is True

        app = FastAPI()

        class Credentials(BaseModel):
            email: str
            password: str
            new_password: str
            refresh_token: str
            code: str

        @app.exception_handler(Exception)
        async def handler(request: Request, exc: Exception):
            sentry_sdk.capture_exception(exc)
            return JSONResponse({"error": "INTERNAL_ERROR"}, status_code=500)

        @app.post("/boom")
        async def boom(body: Credentials):
            raise RuntimeError("boom")

        transport = ASGITransport(app=app, raise_app_exceptions=False)
        async with AsyncClient(transport=transport, base_url="http://test") as client:
            await client.post(
                "/boom",
                json={
                    "email": "user@example.test",
                    "password": "secret-password-1",
                    "new_password": "secret-password-2",
                    "refresh_token": "secret-refresh-token",
                    "code": "secret-reset-code",
                },
                headers={
                    "X-Admin-Secret": "secret-admin-header",
                    "X-Device-Token": "secret-device-token",
                    "X-Health-Token": "secret-health-token",
                },
            )
        sentry_sdk.flush()

        error_events = [e for e in events if e.get("exception")]
        assert error_events, "error event was not captured"
        # Pin the mechanism: the headers reach the event and are scrubbed, not just absent.
        headers = error_events[0]["request"]["headers"]
        assert headers["x-admin-secret"] == "[Filtered]"
        assert headers["x-device-token"] == "[Filtered]"
        assert headers["x-health-token"] == "[Filtered]"
        payload = json.dumps(events)
        for secret in (
            "secret-password-1",
            "secret-password-2",
            "secret-refresh-token",
            "secret-reset-code",
            "secret-admin-header",
            "secret-device-token",
        ):
            assert secret not in payload, secret
    finally:
        # Do not leave a live client (100% tracing) for the rest of the session.
        sentry_sdk.init(dsn="")
