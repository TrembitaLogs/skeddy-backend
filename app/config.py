import ipaddress
import logging
import re
from typing import Literal
from urllib.parse import urlsplit, urlunsplit

from pydantic import computed_field, model_validator
from pydantic_settings import BaseSettings, SettingsConfigDict

# http:// is allowed only for localhost / 127.0.0.1 dev frontends (any port), and only
# on staging; production rejects loopback origins. Other http:// origins are blocked.
_LOCALHOST_HTTP_RE = re.compile(r"^http://(localhost|127\.0\.0\.1)(:\d+)?$")


def _is_loopback_origin(origin: str) -> bool:
    host = urlsplit(origin).hostname or ""
    if host == "localhost" or host.endswith(".localhost"):
        return True
    try:
        return ipaddress.ip_address(host).is_loopback
    except ValueError:
        return False


def _is_placeholder(secret: str) -> bool:
    """True for the .env.example style values ("your-...", "...change-in-production")."""
    lowered = secret.lower()
    return lowered.startswith("your-") or "change" in lowered


# Rides, transactions and accept failures older than this are deleted.
RETENTION_WEEKS = 8


class Settings(BaseSettings):
    model_config = SettingsConfigDict(env_file=".env", env_file_encoding="utf-8", extra="ignore")

    # Database
    DATABASE_URL: str
    DB_POOL_SIZE: int = 5
    DB_MAX_OVERFLOW: int = 10

    # Redis
    REDIS_URL: str
    REDIS_PASSWORD: str = ""

    @computed_field  # type: ignore[prop-decorator]
    @property
    def redis_dsn(self) -> str:
        """Effective Redis URL with REDIS_PASSWORD injected if missing in URL."""
        if not self.REDIS_PASSWORD:
            return self.REDIS_URL

        parts = urlsplit(self.REDIS_URL)
        # Don't inject if URL already carries any credentials (username or password,
        # even if empty) — avoids silently dropping a Redis ACL username.
        if parts.username is not None or parts.password is not None:
            return self.REDIS_URL

        netloc = f":{self.REDIS_PASSWORD}@{parts.hostname or 'localhost'}"
        if parts.port:
            netloc += f":{parts.port}"
        return urlunsplit((parts.scheme, netloc, parts.path, parts.query, parts.fragment))

    # JWT
    JWT_SECRET: str
    JWT_ALGORITHM: str = "HS256"
    JWT_ACCESS_TOKEN_EXPIRE_HOURS: int = 24
    JWT_REFRESH_TOKEN_EXPIRE_DAYS: int = 30

    # Email
    EMAIL_HOST: str = ""
    EMAIL_PORT: int = 587
    EMAIL_USER: str = ""
    EMAIL_PASSWORD: str = ""
    EMAIL_FROM: str = ""

    # Firebase
    FIREBASE_CREDENTIALS_PATH: str = ""
    FIREBASE_CREDENTIALS_JSON: str = ""

    # Google Play Billing
    GOOGLE_PLAY_CREDENTIALS_JSON: str = ""
    GOOGLE_PLAY_CREDENTIALS_PATH: str = ""
    GOOGLE_PLAY_PACKAGE_NAME: str = ""

    # Sentry
    SENTRY_DSN: str = ""
    # 0.0 disables performance tracing; raise to 0.05-0.2 in prod
    SENTRY_TRACES_SAMPLE_RATE: float = 0.0

    # App settings
    DEFAULT_SEARCH_INTERVAL_SECONDS: int = 30
    MIN_SEARCH_APP_VERSION: str = "1.0.0"
    SEARCH_APP_UPDATE_URL: str = "https://usc1.contabostorage.com/24e442a8a38a481386fad53f3ff02216:skeddy-search-releases/search/skeddy-search-latest.apk"

    # Ping intervals (seconds)
    PING_INTERVAL_INACTIVE: int = 60
    PING_INTERVAL_FORCE_UPDATE: int = 300

    # Ping service constants
    BATCH_DEDUP_TTL: int = 3600
    DEFAULT_CYCLE_DURATION_MS: int = 15000
    MIN_INTERVAL_SECONDS: int = 5
    SAFETY_MULTIPLIER: int = 2

    # Auth code TTLs and attempt limits
    RESET_CODE_TTL: int = 900  # 15 minutes
    RESET_CODE_MAX_ATTEMPTS: int = 5
    VERIFY_CODE_TTL: int = 1800  # 30 minutes
    VERIFY_CODE_MAX_ATTEMPTS: int = 5
    # Wrong reset or verification codes in 24 h, across all codes: per address and
    # client network, and per address in total. One stranger must not reach the total.
    CODE_MAX_FAILURES_PER_DAY: int = 30
    CODE_MAX_FAILURES_PER_DAY_TOTAL: int = 300

    # Device token expiry (days)
    DEVICE_TOKEN_EXPIRE_DAYS: int = 90

    # Rate limiter fallback (in-memory, when Redis is down)
    RATE_LIMIT_FALLBACK_WINDOW_SECONDS: int = 60
    RATE_LIMIT_FALLBACK_MAX_REQUESTS: int = 30
    RATE_LIMIT_FALLBACK_MAX_KEYS: int = 10_000

    # Health Monitor
    HEALTH_CHECK_INTERVAL_MINUTES: int = 5
    OFFLINE_NOTIFICATION_THRESHOLD_MINUTES: int = 30

    # CORS
    CORS_ORIGINS: str = ""  # comma-separated allowed origins, e.g. "https://admin.skeddy.app"

    # Admin Panel
    ADMIN_USERNAME: str = "admin"
    ADMIN_PASSWORD: str = ""  # bcrypt hash of admin password
    ADMIN_SECRET_KEY: str = ""
    # Unlocks component details on GET /health (X-Health-Token header); empty disables them.
    HEALTH_DETAILS_TOKEN: str = ""
    ADMIN_ALLOWED_IPS: str = (
        ""  # comma-separated IPs, e.g. "10.0.0.1,192.168.1.0/24"; empty = no restriction
    )

    # Client documentation on /docs: own login, separate from the admin panel
    DOCS_USERNAME: str = "docs"
    DOCS_PASSWORD: str = ""  # bcrypt hash; empty = /docs returns 404
    DOCS_DIR: str = "/app/secrets/api-docs"  # private HTML files, not in this repository

    # Backup
    BACKUP_DIR: str = "/backups"

    # Server
    HOST: str = "0.0.0.0"
    PORT: int = 8000
    DEBUG: bool = False

    # Environment identifier (dev, staging, production). Defaults to production so a
    # deploy that forgets it still gets the production checks below.
    ENVIRONMENT: Literal["dev", "staging", "production"] = "production"

    # Public-facing API base URL used by Swagger UI as the OpenAPI `servers[0].url`.
    # When empty (dev default), Swagger UI falls back to the current host
    # (relative URLs). On beta/prod set to e.g. https://api.beta.skeddy.net so
    # `Try it out` requests hit the API host, not the admin host that serves the docs.
    API_BASE_URL: str = ""

    # App version (set via APP_VERSION env var; Docker passes it via ARG/ENV; defaults to "dev")
    APP_VERSION: str = "dev"

    @model_validator(mode="after")
    def _validate_secrets_and_cors(self) -> "Settings":
        """Reject unsafe settings; production/staging get the stricter checks."""
        _logger = logging.getLogger(__name__)

        # Secrets (all environments): a copied .env.example must not start the app.
        if not self.ADMIN_SECRET_KEY:
            raise ValueError("ADMIN_SECRET_KEY must be set (it signs admin session cookies)")
        for name in ("JWT_SECRET", "ADMIN_SECRET_KEY", "HEALTH_DETAILS_TOKEN"):
            if _is_placeholder(getattr(self, name)):
                raise ValueError(
                    f"{name} is a placeholder value; set a random secret "
                    "(e.g. `openssl rand -hex 32`)"
                )

        if self.ENVIRONMENT == "dev":
            return self

        # Production/staging: enforce minimum JWT_SECRET length
        if len(self.JWT_SECRET) < 32:
            raise ValueError("JWT_SECRET must be at least 32 characters in production/staging")

        if not self.ADMIN_PASSWORD:
            raise ValueError("ADMIN_PASSWORD must be set in production (bcrypt hash required)")
        if not self.ADMIN_SECRET_KEY or len(self.ADMIN_SECRET_KEY) < 32:
            raise ValueError(
                "ADMIN_SECRET_KEY must be set and at least 32 characters in production/staging"
            )
        if not self.CORS_ORIGINS:
            raise ValueError("CORS_ORIGINS must be set in production/staging environments")
        non_https = [
            o.strip()
            for o in self.CORS_ORIGINS.split(",")
            if o.strip()
            and not o.strip().startswith("https://")
            and not _LOCALHOST_HTTP_RE.match(o.strip())
        ]
        if non_https:
            raise ValueError(
                "CORS_ORIGINS must use HTTPS in production/staging "
                f"(http:// allowed only for localhost/127.0.0.1): {non_https}"
            )
        if self.ENVIRONMENT == "production":
            # Loopback origins are for frontend developers on the staging stack only.
            loopback = [
                o.strip() for o in self.CORS_ORIGINS.split(",") if _is_loopback_origin(o.strip())
            ]
            if loopback:
                raise ValueError(
                    f"CORS_ORIGINS must not include localhost in production: {loopback} "
                    "(ENVIRONMENT is production; set ENVIRONMENT=dev or staging for "
                    "local or test stacks)"
                )
        if not self.SENTRY_DSN:
            _logger.warning("SENTRY_DSN is not set — error tracking is disabled")
        return self


settings = Settings()
