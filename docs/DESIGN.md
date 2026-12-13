# Skeddy Backend — Architectural Design

## Overview

Skeddy Backend is the coordination server for two Android applications:

- **Skeddy Main** — the primary driver/rider app (authentication, ride events, billing, profile management).
- **Skeddy Search** — a companion search app that runs in the background on a separate device and pings the server to detect available rides in real time.

Core responsibilities: user authentication, credit-based billing via Google Play, ride event coordination, device pairing between Main and Search devices, push notifications via Firebase Cloud Messaging, geographic clustering of search devices, and an operator admin panel.

---

## Tech Stack

All versions are lower-bound constraints from `pyproject.toml`.

| Component | Library | Version |
|---|---|---|
| HTTP framework | FastAPI | ≥ 0.135 |
| ASGI server | Uvicorn (standard) | ≥ 0.40 |
| ORM | SQLAlchemy 2.x async | ≥ 2.0.46 |
| DB driver | asyncpg | ≥ 0.31 |
| DB engine | PostgreSQL 17 | (docker-compose) |
| Cache / sessions / blacklist | redis.asyncio | ≥ 7.1.1 |
| Migrations | Alembic | ≥ 1.18 |
| Validation + settings | Pydantic v2 / pydantic-settings | ≥ 2.12 |
| Auth tokens | PyJWT (HS256) | ≥ 2.11 |
| Password hashing | bcrypt | ≥ 4.2 |
| Push notifications | firebase-admin | ≥ 7.3 |
| Billing | google-api-python-client + google-auth | ≥ 2.190 / 2.48 |
| Rate limiting | SlowAPI + Redis storage | ≥ 0.1.9 |
| Admin UI | SQLAdmin (sqladmin) | ≥ 0.24 |
| Session middleware | itsdangerous | ≥ 2.2 |
| Geographic clustering | h3 | ≥ 4.2 |
| Caching utilities | cachetools | ≥ 7.0 |
| Email delivery | aiosmtplib | ≥ 5.1 |
| Error tracking | sentry-sdk[fastapi] | ≥ 2.52 |
| Structured logging | python-json-logger | ≥ 4.0 |
| Testing | pytest + pytest-asyncio (asyncio_mode=auto) | ≥ 9.0 / 1.3 |
| Linting | ruff | ≥ 0.15 |
| Type checking | mypy (strict) | ≥ 1.19 |

---

## Layering

```
┌──────────────────────────┐
│  FastAPI Routers          │  ← HTTP boundary; auth deps, request/response schemas
├──────────────────────────┤
│  Services                 │  ← business logic; no HTTP awareness
├──────────────────────────┤
│  Models (SQLAlchemy ORM)  │  ← persistence; mapped columns, relationships
└──────────────────────────┘
```

**Rule:** Routers must not contain business logic — they validate input, invoke service functions, and return response schemas. Services must not import or reference FastAPI types (`Request`, `Response`, `HTTPException` is the one exception for raising domain errors). Models must not import from routers or services.

---

## Module Map

### `app/routers/`

Each file is an `APIRouter` mounted under `/api/v1`. All routes receive the `sync_language_dependency` (reads `X-Language` header, persists preferred language to the user record).

| File | Endpoints |
|---|---|
| `auth.py` | `POST /register`, `POST /login`, `POST /refresh`, `GET /me`, `POST /verify-email`, `POST /resend-verification`, `POST /change-email`, `POST /change-password`, `POST /logout`, `DELETE /account`, `POST /request-reset`, `POST /reset-password`, `POST /search-login` |
| `credits.py` | `POST /credits/purchase` (Google Play validation + credit grant), `POST /credits/restore` (purchase recovery for user) |
| `fcm.py` | `POST /fcm/register` (register FCM token for push notifications) |
| `filters.py` | `GET /filters`, `PUT /filters` (search schedule + preferences) |
| `ping.py` | `POST /ping` (Search App heartbeat; triggers ride verification) |
| `profile.py` | `PATCH /profile` (update phone, timezone, etc.) |
| `rides.py` | `POST /rides` (create ride event), `GET /rides/events` (paginated event stream) |
| `demo.py` | `POST /demo/rides` (log a ride by hand in `manual_rides`: no credits, no verification), `GET /demo/rides` (every user's manual rides) |
| `search.py` | `POST /search/start`, `POST /search/stop`, `GET /search/status`, `POST /search/device-override` |

A separate `GET /health` route at the app root reports `{"status": "ok"|"degraded"}`, with component details exposed only when the `X-Health-Token` header matches `HEALTH_DETAILS_TOKEN` (a monitoring token separate from `ADMIN_SECRET_KEY`; empty disables details). Rate-limited at 30 req/min per IP to deter token probing.

### `app/services/`

| Module | Purpose |
|---|---|
| `auth_service.py` | JWT creation/decoding, bcrypt hashing/verification, account lockout via Redis, refresh-token rotation |
| `pairing_service.py` | Device pairing code generation/validation; links Search device to Main user account |
| `credit_service.py` | Credit balance reads/writes, Google Play purchase token deduplication, balance cache in Redis |
| `legacy_credit_service.py` | Migration bridge for pre-rewrite credit records |
| `google_play_service.py` | Google Play Developer API calls — purchase validation and consume |
| `fcm_service.py` | Firebase Cloud Messaging wrappers; sends typed push payloads; lazy initialization |
| `email_service.py` | Async SMTP email delivery via aiosmtplib; uses DB-stored templates (`EmailTemplate` model) |
| `search_service.py` | Search status transitions (start/stop), device availability checks |
| `ping_service/` | Ping handling package: schedule checking (`schedule.py`), ride verification logic (`verification.py`), dynamic interval calculation (`orchestration.py`), device stats (`stats.py`) |
| `ride_service/` | Ride creation package: billing deduction (`billing.py`), CRUD (`crud.py`), event construction (`events.py`), pickup-time estimation (`pickup_time.py`), verification (`verification.py`) |
| `config_service/` | App-level config read from `AppConfig` model (clustering params, search intervals, etc.) with Redis caching |
| `cluster_service.py` | H3 hexagonal-grid clustering: `build_clusters` (Union-Find), Redis read/write, cluster-gate Lua script for atomic search coordination |
| `filter_service.py` | User search filter retrieval with defaults |

### `app/models/`

SQLAlchemy 2.x declarative models. All primary keys are UUID.

| Model | Description |
|---|---|
| `User` | Account: email (unique), bcrypt password hash, optional phone, FCM token, language, `email_verified` flag |
| `RefreshToken` | Opaque tokens linked to User; rotated on each `/refresh`; cleaned up daily |
| `PairedDevice` | One Search device per user: device ID, device token, timezone, ping stats, offline notification flag |
| `SearchStatus` | Per-user flag (`is_active`) controlling whether the Search app is actively searching |
| `SearchFilters` | User's working schedule and search preferences (days, time window, radius) |
| `Ride` | Ride event with JSONB data field, `verification_status` (PENDING/CONFIRMED/CANCELLED), `verification_deadline` |
| `CreditBalance` | Denormalized credit balance per user (one-to-one); non-negative enforced by DB constraint |
| `CreditTransaction` | Append-only ledger: `PURCHASE`, `RIDE_CHARGE`, `REFUND`, `ADMIN_ADJUSTMENT`; `reference_id` FK to Ride |
| `PurchaseOrder` | Google Play order lifecycle: PENDING → CONSUMED → VERIFIED (or FAILED); deduplication via `order_id` |
| `ManualRide` | Ride a driver logs by hand via `/demo/rides`: pickup/online time, addresses, cost, currency; no credits, no verification |
| `AcceptFailure` | Tracks repeated failed ride-accept events for a user (penalty input for clustering) |
| `AppConfig` | Key-value config table for runtime-tunable settings (e.g. clustering parameters) |
| `EmailTemplate` | DB-stored email templates rendered for verification/reset/welcome emails |
| `PushTemplate` | DB-stored FCM push notification templates |
| `LegacyCredit` | Read-only migration table for pre-rewrite credits |

**Key relationships:** `User` → `PairedDevice` (one-to-one), `User` → `CreditBalance` (one-to-one), `User` → `Ride` (one-to-many), `User` → `CreditTransaction` (one-to-many, via `CreditBalance`), `CreditTransaction.reference_id` → `Ride.id` (nullable FK).

### `app/middleware/`

Middleware is registered in `app/main.py`. Starlette processes middleware in reverse-registration order (last registered runs first on request).

| Module | Purpose |
|---|---|
| `CORSMiddleware` | Cross-origin requests; in production HTTPS origins only (`CORS_ORIGINS` env var, validated at startup) |
| `CSRFMiddleware` | Origin-header CSRF check for state-mutating requests |
| `SessionMiddleware` | Starlette cookie sessions for admin panel; HTTPS-only in non-dev environments |
| `SecurityHeadersMiddleware` | Injects `X-Frame-Options: DENY`, `Strict-Transport-Security`, `Content-Security-Policy`, `X-Content-Type-Options`, `Referrer-Policy`, `Permissions-Policy`; separate CSP for admin routes |
| `ContentTypeMiddleware` | Rejects non-`application/json` bodies on write methods |
| `RequestIdMiddleware` | Generates `X-Request-ID` UUID per request; stores in context var for structured logs |
| `RateLimiter` (SlowAPI) | Per-IP rate limiting backed by Redis; falls back to an in-memory sliding-window store if Redis is unavailable |
| `error_handler.py` | Registers `HTTPException` and `RequestValidationError` handlers; normalizes all errors to `{"error": {"code": "...", "message": "..."}}` |
| `logging.py` | Configures `python-json-logger` for structured JSON output; respects `DEBUG` setting |
| `language_sync.py` | FastAPI dependency (not a middleware class) — reads `X-Language` header, persists to `User.language` if changed |

### `app/tasks/`

Eight background tasks launched at startup via `asyncio.create_task`, each wrapped in `supervise()`.

| Task name | File | Cadence | Purpose |
|---|---|---|---|
| `health-check` | `health_check.py` | Every 5 min (configurable) | Iterates active paired devices; sends `SEARCH_OFFLINE` FCM push when elapsed since last ping exceeds threshold and user is within their working schedule; resets flag when device recovers |
| `token-cleanup` | `token_cleanup.py` | Every 24 h | Deletes expired `RefreshToken` rows and expired `PairedDevice` rows (past `expires_at`) |
| `data-cleanup` | `data_cleanup.py` | Every 24 h (1 h startup offset) | Deletes `Ride` rows older than 8 weeks in batches; nulls `CreditTransaction.reference_id` first to prevent orphan FK errors |
| `low-balance-reminder` | `low_balance_reminder.py` | Every 24 h (2 h startup offset) | Sends `CREDITS_LOW` FCM push to users whose balance is above zero but below the max ride cost; deduplicates via a 24 h Redis key |
| `ride-verification` | `ride_verification.py` | Every 5 min (20 s startup offset) | Fallback for rides whose `verification_deadline` passed without real-time resolution; uses the same `process_expired_verifications` logic as the ping handler |
| `purchase-recovery` | `purchase_recovery.py` | Every 5 min (40 s startup offset) | Finalizes `PurchaseOrder` rows stuck in CONSUMED state (Google Play consume succeeded, credit grant failed); uses atomic status transition to prevent double crediting |
| `balance-reconciliation` | `balance_reconciliation.py` | Every 24 h (4 h startup offset) | Verifies `CreditBalance.balance` matches the transaction ledger sum; uses Redis checkpoints for incremental runs; full audit weekly or on detected mismatch |
| `cluster-manager` | `cluster_manager.py` | Every 5 min (configurable) | Reads eligible devices, builds H3-based geographic clusters via Union-Find, writes cluster state to Redis; new state written before stale keys are removed |

### `app/dependencies/`

FastAPI dependency providers injected via `Depends()`.

| File | Providers |
|---|---|
| `auth.py` | `get_current_user` — decodes and validates JWT access token; raises `INVALID_OR_EXPIRED_TOKEN` on failure |
| `device_auth.py` | `get_paired_device` — validates `X-Device-Id` + `X-Device-Token` headers for Search App routes |
| `redis.py` | `get_redis` — yields the shared Redis client; raises `RuntimeError` (→ HTTP 500 `INTERNAL_ERROR`) if `init_redis()` was not called in lifespan |

### `app/utils/`

| File | Purpose |
|---|---|
| `task_supervisor.py` | `supervise(loop_function, name=...)` runs `loop_function()` in an `asyncio` task. Pass the function, not a coroutine. On any `Exception` it logs ERROR, calls `sentry_sdk.capture_exception` and restarts the loop after 30 s, doubling up to 300 s (reset after a run longer than 300 s). Cancellation stops the task without a restart or a Sentry event, also when the cancel surfaces as another error |
| `service_account.py` | `load_service_account_credentials(...)` loads a service-account JSON from file path (preferred) or inline JSON env var; used by Firebase and Google Play initializers |
| `codes.py` | Verification/reset code generation helpers |
| `pagination.py` | Cursor-based pagination utilities for ride events |

---

## Error Response Contract

All API errors return a consistent JSON envelope:

```json
{"error": {"code": "ERROR_CODE", "message": "Human-readable description"}}
```

`code` is a stable machine-readable string that clients use for localization. `message` is an English fallback for debugging. The full catalog of codes is in `app/middleware/error_handler.py` (`ERROR_MESSAGES` dict), covering auth, device, pairing, validation, resource, billing, rate-limit, and service errors.

HTTP status codes follow REST conventions: 400 for validation, 401 for auth, 403 for forbidden, 404 for not found, 409 for conflicts, 422 for schema errors, 429 for rate limit / account lockout, 503 for service unavailable.

---

## Auth Overview

Full details deferred to `AUTH.md` (Task 16). Summary:

- **Tokens:** JWT HS256 access tokens (24 h) + opaque refresh tokens (30 d), refresh-rotation on every `/refresh` call.
- **Passwords:** bcrypt (cost 12); inputs truncated to 72 bytes before hashing to match bcrypt's byte limit.
- **Blacklist:** Redis stores revoked JWT JTI values; checked on every authenticated request.
- **Account lockout:** Redis counters; 5 failures → 15 min lockout; 10 failures → 1 h lockout.
- **Email verification:** 6-digit codes (30 min TTL, max 5 attempts); required before search can be started.
- **Password reset:** 6-digit codes (15 min TTL, max 5 attempts).
- **Search App auth:** separate `X-Device-Id` + `X-Device-Token` header scheme for the Search device (no JWT).

---

## Security

- All secrets supplied via environment variables (see `.env.example`). Service account keys (Firebase, Google Play) mounted as files via Docker secrets; file path takes precedence over inline JSON env var.
- Startup rejects, in every environment: an empty `ADMIN_SECRET_KEY` and placeholder secrets (`your-...`, `...change...`) in `JWT_SECRET`, `ADMIN_SECRET_KEY`, `HEALTH_DETAILS_TOKEN`. `ENVIRONMENT` must be `dev`, `staging` or `production` and defaults to `production` (it also sets the admin cookies' `Secure` flag, off only in `dev`, and the Sentry environment tag); production/staging also reject non-HTTPS CORS origins (http:// only for localhost; production rejects loopback origins altogether, staging keeps them for frontend developers), weak JWT secret (< 32 chars), missing `ADMIN_PASSWORD`, `ADMIN_SECRET_KEY` < 32 chars.
- HTTPS-only CORS in production/staging; validated at process startup by `Settings` model validator.
- HSTS (2-year max-age, includeSubDomains), CSP, `X-Frame-Options: DENY`, `X-Content-Type-Options: nosniff` on every response (see `app/middleware/security_headers.py`).
- Admin panel: bcrypt password hash, IP allowlist (CIDR-based, `ADMIN_ALLOWED_IPS`), timing-safe username comparison to prevent enumeration.
- Rate limiting: SlowAPI backed by Redis with automatic in-memory fallback (sliding window, configurable limits).
- CSRF protection: origin-header check on state-mutating requests.
- Health endpoint hides component detail unless the `X-Health-Token` header matches `HEALTH_DETAILS_TOKEN`.
- Admin CSV exports prefix text cells that start with `=`, `+`, `-`, `@`, tab or CR with `'` (`SafeCsvModelView`), so spreadsheets do not run them as formulas. The same `'` goes before such a character when it follows `;`, tab, CR or LF inside a cell, or leading blanks or quotes: a sheet that splits on `;` or tab, or trims the cell, would start a formula there.
- Admin Swagger UI loads a pinned `swagger-ui-dist` version with SRI hashes.

---

## Database

- PostgreSQL 17 (defined in `docker-compose.yml`).
- 22 Alembic migrations under `migrations/versions/`.
- CI runs `alembic upgrade head` before deploying the new container image (no manual SSH required).
- Async sessions via SQLAlchemy 2.x async engine with asyncpg driver. Pool size and overflow configurable via `DB_POOL_SIZE` / `DB_MAX_OVERFLOW` env vars.

---

## Observability

- **Error tracking:** Sentry with `FastApiIntegration`; enabled when `SENTRY_DSN` is set. Background task crashes reported via `task_supervisor.py`. Events carry no frame locals and no request bodies; `X-Admin-Secret`, `X-Health-Token` and `X-Device-Token` headers are scrubbed (see `init_sentry` in `app/main.py`).
- **Structured logs:** `python-json-logger` produces JSON lines; `DEBUG` env var controls log level.
- **Request correlation:** `RequestIdMiddleware` injects a UUID `X-Request-ID` on every request; included in log records for tracing.
- **Health endpoint:** `GET /health` — returns `{"status": "ok"|"degraded"}` with optional per-component detail gated by admin secret. Rate-limited to 30 req/min per IP.

---

## Testing

- pytest with `asyncio_mode = "auto"` (all async tests run without decorator).
- Real PostgreSQL via Docker / testcontainers (see `tests/conftest.py`); no mocked DB.
- Coverage threshold: 85% (`--cov-fail-under=85`), enforced in CI. Current actual coverage ~94.6%.
- Approximately 1,977 test functions across 131 test files at time of writing.
- Load tests under `tests/load/` are excluded from the default run (`--ignore=tests/load`).

---

## Deployment

- Docker multi-stage build using `uv` for dependency installation.
- Runs as non-root user (`nonroot:nonroot`, UID 999).
- GitHub Actions CI pipeline: lint (ruff) → type-check (mypy) → dependency audit (pip-audit) → test (pytest) → deploy.
- Production: served behind nginx with Let's Encrypt TLS termination (see `nginx/` directory).
- App version passed in at build time via Docker `ARG`/`ENV`; accessible as `settings.APP_VERSION`.

---

## Admin Panel

SQLAdmin-based web UI mounted at `/admin`. Features:

- Full CRUD views for all major models (User, Ride, CreditBalance, CreditTransaction, PurchaseOrder, PairedDevice, AppConfig, EmailTemplate, PushTemplate, etc.).
- Custom dashboard and cluster map views.
- Database backup trigger (`BackupView`).
- Auth: bcrypt-hashed `ADMIN_PASSWORD`, optional IP allowlist, `ADMIN_SECRET_KEY` for session signing.
- Relaxed CSP for admin routes only (SQLAdmin requires inline scripts and CDN assets).
