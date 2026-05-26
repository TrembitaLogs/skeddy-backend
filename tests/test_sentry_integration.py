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
