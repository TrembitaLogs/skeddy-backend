import asyncio
import hmac
import logging
from contextlib import asynccontextmanager

import sentry_sdk
from fastapi import APIRouter, Depends, FastAPI, Header, Request, Response
from fastapi.middleware.cors import CORSMiddleware
from redis.exceptions import RedisError
from sentry_sdk.integrations.fastapi import FastApiIntegration
from sentry_sdk.scrubber import DEFAULT_DENYLIST, EventScrubber
from sqlalchemy import text
from sqlalchemy.exc import SQLAlchemyError
from starlette.middleware.sessions import SessionMiddleware

import app.redis as redis_mod
from app.admin import setup_admin
from app.config import settings
from app.database import AsyncSessionLocal
from app.middleware.body_size import RequestBodySizeMiddleware
from app.middleware.content_type import ContentTypeMiddleware
from app.middleware.csrf import CSRFMiddleware
from app.middleware.error_handler import register_exception_handlers
from app.middleware.language_sync import sync_language_dependency
from app.middleware.logging import setup_logging
from app.middleware.rate_limiter import limiter, setup_rate_limiter
from app.middleware.request_id import RequestIdMiddleware
from app.middleware.security_headers import SecurityHeadersMiddleware
from app.redis import close_redis, init_redis
from app.routers.auth import router as auth_router
from app.routers.credits import router as credits_router
from app.routers.demo import router as demo_router
from app.routers.docs import router as docs_router
from app.routers.fcm import router as fcm_router
from app.routers.filters import router as filters_router
from app.routers.ping import router as ping_router
from app.routers.profile import router as profile_router
from app.routers.rides import router as rides_router
from app.routers.search import router as search_router
from app.schemas.errors import responses_for
from app.services.fcm_service import initialize_firebase
from app.tasks.balance_reconciliation import run_balance_reconciliation
from app.tasks.cluster_manager import run_cluster_manager
from app.tasks.data_cleanup import cleanup_old_data
from app.tasks.health_check import check_device_health
from app.tasks.low_balance_reminder import run_low_balance_reminder
from app.tasks.purchase_recovery import run_purchase_recovery
from app.tasks.purchase_refunds import run_purchase_refunds
from app.tasks.ride_verification import run_verification_fallback
from app.tasks.token_cleanup import cleanup_expired_tokens
from app.utils.task_supervisor import supervise

setup_logging(debug=settings.DEBUG)


def init_sentry() -> bool:
    """Initialize Sentry SDK if SENTRY_DSN is set. Returns True iff initialized."""
    if not settings.SENTRY_DSN:
        return False
    release = settings.APP_VERSION if settings.APP_VERSION != "dev" else None
    sentry_sdk.init(
        dsn=settings.SENTRY_DSN,
        environment=settings.ENVIRONMENT,
        release=release,
        traces_sample_rate=settings.SENTRY_TRACES_SAMPLE_RATE,
        send_default_pii=False,
        integrations=[FastApiIntegration()],
        # Request bodies and frame locals carry passwords, reset codes and tokens.
        include_local_variables=False,
        max_request_body_size="never",
        # Custom auth headers are not in the SDK's default sensitive list.
        event_scrubber=EventScrubber(
            denylist=[*DEFAULT_DENYLIST, "x-admin-secret", "x-device-token", "x-health-token"]
        ),
    )
    return True


init_sentry()

logger = logging.getLogger(__name__)

SHUTDOWN_TIMEOUT_SECONDS = 5


@asynccontextmanager
async def lifespan(app: FastAPI):
    # Startup — create Redis client via DI-friendly lifecycle
    init_redis()

    try:
        initialize_firebase()
    except (ValueError, FileNotFoundError, KeyError):
        logger.warning("Firebase not initialized — push notifications disabled")

    tasks = [
        supervise(check_device_health, name="health-check"),
        supervise(cleanup_expired_tokens, name="token-cleanup"),
        supervise(cleanup_old_data, name="data-cleanup"),
        supervise(run_low_balance_reminder, name="low-balance-reminder"),
        supervise(run_verification_fallback, name="ride-verification"),
        supervise(run_purchase_recovery, name="purchase-recovery"),
        supervise(run_purchase_refunds, name="purchase-refunds"),
        supervise(run_balance_reconciliation, name="balance-reconciliation"),
        supervise(run_cluster_manager, name="cluster-manager"),
    ]

    yield

    # Shutdown — cancel background tasks. A task cancelled mid-query can raise a
    # DB error instead of CancelledError, or swallow the cancel and keep looping:
    # asyncio.wait neither re-raises nor waits forever (supervise logs the errors).
    # A second cancel stops a task that swallowed the first one.
    for task in tasks:
        task.cancel()
    _, pending = await asyncio.wait(tasks, timeout=SHUTDOWN_TIMEOUT_SECONDS)
    for task in pending:
        task.cancel()
    if pending:
        await asyncio.wait(pending, timeout=SHUTDOWN_TIMEOUT_SECONDS)

    # Close Redis connection pool to prevent connection leaks
    await close_redis()


_openapi_servers: list[dict[str, str]] = (
    [{"url": settings.API_BASE_URL, "description": settings.ENVIRONMENT}]
    if settings.API_BASE_URL
    else []
)

app = FastAPI(
    title="Skeddy API",
    version=settings.APP_VERSION,
    lifespan=lifespan,
    docs_url=None,
    redoc_url=None,
    openapi_url=None,
    servers=_openapi_servers,
)

register_exception_handlers(app)

# Setup admin panel
setup_admin(app)

cors_origins = [o.strip() for o in settings.CORS_ORIGINS.split(",") if o.strip()]
app.add_middleware(
    CORSMiddleware,
    allow_origins=cors_origins,
    allow_credentials=True,
    allow_methods=["GET", "POST", "PUT", "PATCH", "DELETE", "OPTIONS"],
    allow_headers=[
        "Authorization",
        "Content-Type",
        "Accept",
        "X-Device-Id",
        "X-Device-Token",
        "X-Language",
        "X-Request-ID",
    ],
)
app.add_middleware(
    CSRFMiddleware, allowed_origins=cors_origins or [f"http://{settings.HOST}:{settings.PORT}"]
)
app.add_middleware(
    SessionMiddleware,
    secret_key=settings.ADMIN_SECRET_KEY,
    https_only=settings.ENVIRONMENT != "dev",
    same_site="lax",
    max_age=8 * 60 * 60,
)
app.add_middleware(SecurityHeadersMiddleware)
app.add_middleware(ContentTypeMiddleware)
app.add_middleware(RequestBodySizeMiddleware)
app.add_middleware(RequestIdMiddleware)

setup_rate_limiter(app)


@app.get(
    "/health",
    responses=responses_for(
        {
            429: ["RATE_LIMIT_EXCEEDED"],
            500: ["INTERNAL_ERROR"],
        }
    ),
)
@limiter.limit("30/minute")
async def health_check(
    request: Request,
    response: Response,
    x_health_token: str = Header("", alias="X-Health-Token"),
):
    postgres_ok = False
    redis_ok = False

    try:
        async with AsyncSessionLocal() as session:
            await session.execute(text("SELECT 1"))
        postgres_ok = True
    except (SQLAlchemyError, OSError):
        logger.warning("Health check: PostgreSQL unavailable", exc_info=True)

    try:
        if redis_mod.redis_client is not None:
            await redis_mod.redis_client.ping()  # type: ignore[misc]
            redis_ok = True
        else:
            logger.warning("Health check: Redis not initialized")
    except (RedisError, OSError):
        logger.warning("Health check: Redis unavailable", exc_info=True)

    status = "ok" if postgres_ok and redis_ok else "degraded"

    # Component details only for the monitoring token (never the admin session key).
    show_details = bool(settings.HEALTH_DETAILS_TOKEN) and hmac.compare_digest(
        x_health_token.encode(), settings.HEALTH_DETAILS_TOKEN.encode()
    )
    if show_details:
        return {
            "status": status,
            "postgres": "ok" if postgres_ok else "unavailable",
            "redis": "ok" if redis_ok else "unavailable",
            "rate_limiter_fallback": limiter.fallback_stats,
        }
    return {"status": status}


v1_router = APIRouter(dependencies=[Depends(sync_language_dependency)])
v1_router.include_router(auth_router)
v1_router.include_router(profile_router)
v1_router.include_router(credits_router)
v1_router.include_router(demo_router)
v1_router.include_router(fcm_router)
v1_router.include_router(filters_router)
v1_router.include_router(ping_router)
v1_router.include_router(rides_router)
v1_router.include_router(search_router)
app.include_router(v1_router, prefix="/api/v1")
app.include_router(docs_router)
