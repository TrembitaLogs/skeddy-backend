# Authentication & Authorization

This document covers the user authentication system implemented in
`app/routers/auth.py`, `app/services/auth_service.py`, and
`app/dependencies/auth.py`. Admin panel authentication is described separately
at the end. For the broader system architecture see `docs/DESIGN.md`.

---

## Endpoints

| Method   | Path                          | Auth required    | Rate limit  | Purpose                                     |
|----------|-------------------------------|------------------|-------------|---------------------------------------------|
| `POST`   | `/api/v1/auth/register`       | Public           | 10/min      | Create account, send welcome email          |
| `POST`   | `/api/v1/auth/login`          | Public           | 10/min      | Password login, return token pair           |
| `POST`   | `/api/v1/auth/refresh`        | Public           | 10/min      | Rotate refresh token, return new token pair |
| `POST`   | `/api/v1/auth/logout`         | Bearer token     | 10/min      | Revoke tokens for current session           |
| `GET`    | `/api/v1/auth/me`             | Bearer token     | 60/min      | Return profile for authenticated user       |
| `POST`   | `/api/v1/auth/verify-email`   | Bearer token     | 10/min      | Confirm 6-digit code, mark email verified   |
| `POST`   | `/api/v1/auth/resend-verification` | Bearer token | 3/hour      | Re-send verification code email             |
| `POST`   | `/api/v1/auth/change-email`   | Bearer token     | 3/hour      | Initiate email change (sends code to new address) |
| `POST`   | `/api/v1/auth/change-password`| Bearer token     | 10/min      | Change password, invalidate all tokens      |
| `POST`   | `/api/v1/auth/request-reset`  | Public           | 1/min       | Request password-reset code via email       |
| `POST`   | `/api/v1/auth/reset-password` | Public           | 10/min      | Apply new password using reset code         |
| `DELETE` | `/api/v1/auth/account`        | Bearer token     | 60/min      | Delete account and revoke access token      |
| `POST`   | `/api/v1/auth/search-login`   | Public           | 5/min       | Search App device authentication            |

Rate limits are enforced by slowapi. Responses include `X-RateLimit-*` and
`Retry-After` headers.

---

## Registration Flow

```
Client                           Server                          Redis / DB
  |                                |                                |
  |-- POST /register ------------->|                                |
  |   { email, password,          |                                |
  |     phone_number? }           |-- INSERT users --------------->|
  |                               |-- INSERT search_filters ------>|
  |                               |-- INSERT search_status ------->|
  |                               |-- INSERT credit_balances ----->|
  |                               |   (balance = 0)                |
  |                               |-- INSERT refresh_tokens ------>|
  |                               |-- COMMIT ---------------------->|
  |                               |                                |
  |                               |-- send_welcome_email --------->|
  |<-- 201 AuthResponse ----------|                                |
  |   { user_id,                  |                                |
  |     access_token,             |                                |
  |     refresh_token }           |                                |
```

**User model fields** (`app/models/user.py`):

| Field                | Type                    | Notes                                      |
|----------------------|-------------------------|--------------------------------------------|
| `id`                 | UUID (PK)               | `uuid4()` default                          |
| `email`              | String(255), unique     |                                            |
| `password_hash`      | String(255)             | bcrypt, cost factor 12                     |
| `phone_number`       | String(20), unique, nullable | Optional, E.164 format                |
| `email_verified`     | Boolean                 | `False` at registration                    |
| `language`           | String(10)              | Default `"en"`                             |
| `password_changed_at`| DateTime(timezone=True), nullable | Updated on every password change |
| `created_at`         | DateTime(timezone=True) | `func.now()` server default                |
| `fcm_token`          | String(500), nullable   | Firebase push-notification token           |
| `legacy_user_id`     | Integer, nullable       | Migration reference from old system        |

**Password hashing**: bcrypt with cost factor `_ROUNDS = 12`
(`app/services/auth_service.py`).

**bcrypt 72-byte cap** (PR #56): bcrypt silently truncates or raises
`ValueError` on inputs longer than 72 bytes depending on the library version.
The schema validator (`PasswordStr` in `app/schemas/auth.py`) rejects passwords
whose UTF-8 encoding exceeds 72 bytes. `hash_password` and `verify_password`
also hard-truncate to `_BCRYPT_MAX_BYTES = 72` bytes before calling bcrypt,
ensuring consistent behavior with hashes created under older library versions.

**Email verification is on-demand**: registration no longer sends a verification
code or writes a `verify_code:{user_id}` key. The client requests verification from a
separate menu via `POST /auth/resend-verification`, which generates and sends the code.
The code is 6 digits, stored in Redis as `verify_code:{user_id}` → JSON
`{"code_hash": "<sha256>", "attempts": 0}`. TTL: `VERIFY_CODE_TTL = 1800` s (30 min).
Max attempts: `VERIFY_CODE_MAX_ATTEMPTS = 5`. Sending a new code (via
`/resend-verification` or `/change-email`) overwrites the existing Redis key.
Registration bonus credits are still granted atomically on first successful
verification, and `POST /search/start` still requires a verified email.

---

## Login Flow

```
POST /api/v1/auth/login
Body: { "email": "...", "password": "..." }

1. check_account_lockout(redis, email)   — raises 429 if locked
2. SELECT user WHERE email = ?
3. verify_password(provided, user.password_hash OR _DUMMY_HASH)
   — always runs bcrypt regardless of whether user was found
4. If user missing OR password wrong:
     record_failed_login(redis, email)
     → 401 INVALID_CREDENTIALS
5. clear_login_attempts(redis, email)
6. create_access_token(user.id)  +  create_refresh_token()
7. save_refresh_token(db, ...)
8. → 200 { user_id, access_token, refresh_token }
```

**Anti-enumeration**: a `_DUMMY_HASH` is pre-computed at module load time.
When the email is not found, `verify_password` runs against `_DUMMY_HASH`
instead of short-circuiting, so response time is indistinguishable from a
real password mismatch.

**Account lockout** (see also [Account Lockout](#account-lockout) section below):
thresholds are `[(5, 900), (10, 3600)]` — 5 failures trigger a 15-minute lock,
10 failures trigger a 1-hour lock. Successful login clears the counter.

**Token pair**: the access token is a signed JWT; the refresh token is a
`secrets.token_urlsafe(32)` opaque string, stored as a SHA-256 hash in the
`refresh_tokens` table.

---

## Refresh Flow

```
POST /api/v1/auth/refresh
Body: { "refresh_token": "<opaque>" }

1. Compute SHA-256(old_refresh_token) → old_hash
2. Check Redis grace cache: refresh_grace:{old_hash}
   — If found, return cached response immediately (handles concurrent retries)
3. SELECT refresh_tokens WHERE token_hash = old_hash
   — 401 INVALID_REFRESH_TOKEN if not found
   — 401 REFRESH_TOKEN_EXPIRED if expires_at < now
4. Delete old token from DB
5. Generate new access_token + refresh_token
6. INSERT new refresh_token into DB
7. Cache response in Redis for 10 s (key: refresh_grace:{old_hash})
8. → 200 { user_id, access_token, refresh_token }
```

**Refresh token rotation**: the old token is deleted before the new one is
issued. Each token can be used exactly once.

**10-second grace window**: concurrent requests using the same refresh token
(e.g., from multiple tabs) will receive the cached response from Redis during
the 10 s window. If Redis is unavailable the grace period is skipped; the
second concurrent request will get a 401.

**Refresh token TTL**: `JWT_REFRESH_TOKEN_EXPIRE_DAYS = 30` days. The expiry is
stored in the `refresh_tokens.expires_at` DB column and checked on every use.

**Refresh token storage**: the raw token is never persisted. Only
`SHA-256(token)` is stored, so a DB compromise does not expose reusable tokens.

---

## Logout

```
POST /api/v1/auth/logout
Headers: Authorization: Bearer <access_token>

1. Authenticate via get_current_user dependency
2. delete_user_refresh_tokens(db, user.id) — removes all sessions
3. blacklist_access_token(redis, access_token)
   — extracts jti and exp, writes blacklist:{jti} → "1" with TTL = remaining lifetime
4. → 200 { "ok": true }
```

Logout revokes all refresh tokens for the account (all devices), not only the
current session. The access token is also immediately invalidated via the Redis
blacklist so it cannot be reused for the remainder of its lifetime.

---

## Password Reset

```
POST /api/v1/auth/request-reset
Body: { "email": "..." }
Rate limit: 1/min

1. SELECT user WHERE email = ?
2. If user exists:
     generate_six_digit_code()
     store_reset_code(redis, email, code)   TTL: 900 s (15 min)
     send_password_reset_code(email, ...)
3. Constant-time delay: ensures >= 0.2 s response regardless of code path
4. → 200 { "ok": true }  (always, to prevent email enumeration)


POST /api/v1/auth/reset-password
Body: { "email": "...", "code": "NNNNNN", "new_password": "..." }
Rate limit: 10/min

1. verify_reset_code(redis, email, code)   — 401 on failure
2. SELECT user WHERE email = ?
3. Update password_hash (bcrypt, cost 12) + password_changed_at = now()
4. COMMIT
5. delete_user_refresh_tokens(db, user.id) — force re-login on all devices
6. delete_reset_code(redis, email)
7. clear_login_attempts(redis, email) — lift failed-login lockout
8. → 200 { "ok": true }
```

**Code storage**: `reset_code:{email}` → JSON `{"code_hash": "<sha256>", "attempts": 0}`.
TTL: `RESET_CODE_TTL = 900` s (15 min).
Max attempts: `RESET_CODE_MAX_ATTEMPTS = 5`.
After 5 failed attempts the key is deleted and the code is invalidated.
Attempts (reset and email verification) are reserved with an atomic `INCR` on
`{code_key}:attempts` before the code is compared, so parallel guesses cannot
exceed the cap. Issuing a new code resets the counter.

**Exponential backoff between failed attempts**: wait
`min(2^(attempts-1), 60)` seconds from `last_failed_at` before another
attempt is accepted. First failure requires 1 s delay; second requires 2 s;
fifth requires 16 s; cap is 60 s. Violated backoff returns
`429 TOO_MANY_ATTEMPTS`.

---

## Change Password

```
POST /api/v1/auth/change-password
Headers: Authorization: Bearer <access_token>
Body: { "current_password": "...", "new_password": "..." }
Rate limit: 10/min

1. Authenticate via get_current_user
2. verify_password(current_password, user.password_hash) — 401 on failure
3. user.password_hash = hash_password(new_password)
4. user.password_changed_at = datetime.now(UTC)
5. COMMIT
6. delete_user_refresh_tokens(db, user.id) — invalidates all refresh tokens
7. → 200 { "ok": true }
```

Setting `password_changed_at` causes all existing access tokens to be rejected
on next use (see [Token Verification](#token-verification)).

---

## Email Change

```
POST /api/v1/auth/change-email
Headers: Authorization: Bearer <access_token>
Body: { "new_email": "...", "password": "..." }
Rate limit: 3/hour

1. verify_password(password, user.password_hash) — 401 on failure
2. Reject if new_email == current email (400 EMAIL_UNCHANGED)
3. Check new_email uniqueness (409 EMAIL_ALREADY_EXISTS)
4. generate_six_digit_code()
5. store_verify_code(redis, user_id, code, new_email=new_email)
   — stores pending new_email alongside the code hash
6. send_email_change_code(new_email, ...)
7. → 200 { "ok": true }

POST /api/v1/auth/verify-email  (same endpoint as initial verification)
— If verify_code Redis entry contains a "new_email" field, applies the
  email change and marks email_verified=True on success.
```

---

## Token Verification

Every endpoint decorated with `Depends(get_current_user)` follows this flow:

```
Authorization: Bearer <access_token>

1. Decode JWT with JWT_SECRET (algorithm: JWT_ALGORITHM = "HS256")
   — return 401 INVALID_OR_EXPIRED_TOKEN on decode failure or expiry

2. Extract sub (user_id) — 401 INVALID_TOKEN_PAYLOAD if missing

3. Extract jti, check Redis: EXISTS blacklist:{jti}
   — 401 TOKEN_REVOKED if blacklisted
   — 503 SERVICE_UNAVAILABLE if Redis is unavailable (fail-closed)

4. SELECT users WHERE id = sub
   — 401 USER_NOT_FOUND if user was deleted

5. If user.password_changed_at IS NOT NULL:
     if token.iat (seconds) < int(user.password_changed_at.timestamp())
       → 401 TOKEN_REVOKED

6. Return User object; inject user_id into request logging context
```

Step 5 ensures tokens issued before a password change are rejected even if they
are not yet expired and have not been explicitly blacklisted.

---

## JWT Structure

Access tokens are HS256-signed JWTs produced by `create_access_token`:

```json
{
  "sub": "<user_id as string UUID>",
  "jti": "<uuid4 string>",
  "iat": 1234567890,
  "exp": 1234567890
}
```

| Claim | Value                          | Notes                                              |
|-------|--------------------------------|----------------------------------------------------|
| `sub` | User UUID as string            | Used to look up the `User` row                     |
| `jti` | UUID v4                        | Unique per token; used for blacklist / revocation  |
| `iat` | Unix timestamp (seconds, UTC)  | Compared against `password_changed_at`             |
| `exp` | Unix timestamp (seconds, UTC)  | `iat + JWT_ACCESS_TOKEN_EXPIRE_HOURS * 3600` (24 h)|

Configuration:
- `JWT_ALGORITHM = "HS256"`
- `JWT_ACCESS_TOKEN_EXPIRE_HOURS = 24`
- `JWT_REFRESH_TOKEN_EXPIRE_DAYS = 30`

Refresh tokens are **not** JWTs. They are `secrets.token_urlsafe(32)` opaque
strings. Only their SHA-256 hash is stored in the database.

---

## Account Lockout

| Threshold  | TTL on counter key  | Effect                         |
|------------|---------------------|--------------------------------|
| 5 failures | 900 s (15 min)      | Account locked for 15 minutes  |
| 10 failures| 3600 s (1 hour)     | Account locked for 1 hour      |

Redis key: `login_attempts:{email}` → string counter.

The counter is shared by `POST /login` and `POST /search-login`: both check the
lockout first, count wrong passwords, and clear the counter on success, so
neither endpoint can be used to bypass the other's lockout.

Counter TTL baseline (`_LOCKOUT_COUNTER_TTL`): 3600 s (1 hour of no activity).
On each failure the counter is incremented and the TTL is reset to the longest
matching threshold (or baseline). The higher-threshold TTL overrides the lower
once crossed. Successful login or a successful password reset deletes the key
immediately.

When Redis is unavailable, `check_account_lockout` logs a warning and allows
the login attempt to proceed (fail-open for availability). Failed-login
recording is also skipped silently when Redis is unavailable.

The lockout check happens before credential verification, so a locked account
receives `429 ACCOUNT_LOCKED` without the server touching bcrypt.

---

## Rate Limits

All limits are per-IP by default (slowapi). Endpoints that require
authentication additionally key on user ID for their per-user limit.

| Endpoint                  | Limit    | Key      |
|---------------------------|----------|----------|
| `POST /register`          | 10/min   | IP       |
| `POST /login`             | 10/min   | IP       |
| `POST /refresh`           | 10/min   | IP       |
| `POST /logout`            | 10/min   | IP       |
| `GET  /me`                | 60/min   | user ID  |
| `POST /verify-email`      | 10/min   | user ID  |
| `POST /resend-verification`| 3/hour  | user ID  |
| `POST /change-email`      | 3/hour   | user ID  |
| `POST /change-password`   | 10/min   | IP       |
| `POST /request-reset`     | 1/min    | IP       |
| `POST /reset-password`    | 10/min   | IP       |
| `DELETE /account`         | 60/min   | user ID  |
| `POST /search-login`      | 5/min    | IP       |
| `GET  /health`            | 30/min   | IP       |

`/health` is not an auth endpoint, but is listed here for completeness — the
per-IP limit exists to deter `X-Admin-Secret` probing via timing differences
in the detailed response. The default unauthenticated response (`{"status":
"ok"|"degraded"}`) is safe to expose to load balancers and uptime checks at a
modest cadence.

Rate-limit headers (`X-RateLimit-Limit`, `X-RateLimit-Remaining`,
`X-RateLimit-Reset`, `Retry-After`) are injected into every response by
slowapi via the `response: Response` parameter present in every handler.

---

## Redis Key Reference

| Key pattern                   | Value                              | TTL                                   |
|-------------------------------|------------------------------------|---------------------------------------|
| `login_attempts:{email}`      | Integer counter (string)           | 900 s / 3600 s / 3600 s baseline      |
| `blacklist:{jti}`             | `"1"`                              | Remaining token lifetime              |
| `verify_code:{user_id}`       | JSON `{code_hash, attempts, ...}`  | `VERIFY_CODE_TTL` = 1800 s            |
| `verify_code:{user_id}:attempts` | Integer attempt counter (atomic `INCR`) | Same as its code              |
| `reset_code:{email}`          | JSON `{code_hash, attempts}`       | `RESET_CODE_TTL` = 900 s              |
| `reset_code:{email}:attempts` | Integer attempt counter (atomic `INCR`) | Same as its code                 |
| `refresh_grace:{token_hash}`  | JSON `{user_id, access_token, ...}`| 10 s                                  |

---

## Admin Authentication

The admin panel (`/admin/`) uses a separate authentication path implemented in
`app/admin/auth.py` via the sqladmin `AuthenticationBackend`.

- **Credentials**: `ADMIN_USERNAME` (default `"admin"`) and `ADMIN_PASSWORD`
  (bcrypt hash, required in production). Compared with
  `secrets.compare_digest(username, settings.ADMIN_USERNAME)` and
  `verify_password(password, settings.ADMIN_PASSWORD)`.
- **IP allowlist**: `ADMIN_ALLOWED_IPS` is a comma-separated list of CIDR
  ranges. Requests from IPs outside the allowlist are denied before credentials
  are checked. If `ADMIN_ALLOWED_IPS` is empty, all IPs are permitted.
- **Session**: Starlette `SessionMiddleware` with `ADMIN_SECRET_KEY` (≥ 32
  characters in production). Session cookie lifetime is `max_age = 8 hours`.
  On successful login the session is cleared and re-populated
  (`request.session.update({"admin_authenticated": True})`) to prevent session
  fixation.
- **Logout**: clears the session entirely.
- **Per-request check**: every admin request calls `authenticate`, which
  re-checks both IP allowlist and `session["admin_authenticated"]`.

For further detail on the admin panel itself see `docs/DESIGN.md`.
