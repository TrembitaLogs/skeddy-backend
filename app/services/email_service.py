import asyncio
import logging
from email.message import EmailMessage

import aiosmtplib
from redis.asyncio import Redis
from redis.exceptions import RedisError
from sqlalchemy.exc import SQLAlchemyError
from sqlalchemy.ext.asyncio import AsyncSession

from app.config import settings
from app.services.config_service import (
    DEFAULT_REGISTRATION_BONUS_CREDITS,
    get_registration_bonus_credits,
)

logger = logging.getLogger(__name__)

# ---------------------------------------------------------------------------
# Fallback templates (used when DB templates are unavailable)
# ---------------------------------------------------------------------------

_FALLBACK_TEMPLATES: dict[str, dict[str, dict[str, str]]] = {
    "VERIFICATION": {
        "en": {
            "subject": "Verify your Skeddy account",
            "body": (
                "Welcome to Skeddy!\n\nYour verification code is:\n\n{code}\n\n"
                "Enter this code in the Skeddy app to verify your email address.\n"
                "This code expires in 24 hours.\n\n"
                "If you didn't create a Skeddy account, you can safely ignore this email.\n\n"
                "\u2014 Skeddy Team"
            ),
        },
    },
    "EMAIL_CHANGE": {
        "en": {
            "subject": "Confirm your new Skeddy email",
            "body": (
                "You requested to change your Skeddy account email to this address.\n\n"
                "Your confirmation code is:\n\n{code}\n\n"
                "Enter this code in the Skeddy app to confirm the change.\n"
                "This code expires in 24 hours.\n\n"
                "If you didn't request this change, you can safely ignore this email.\n\n"
                "\u2014 Skeddy Team"
            ),
        },
    },
    "PASSWORD_RESET": {
        "en": {
            "subject": "Your Skeddy password reset code",
            "body": (
                "Your password reset code is:\n\n{code}\n\n"
                "Enter this code in the Skeddy app to reset your password.\n"
                "This code expires in 15 minutes.\n\n"
                "If you didn't request a password reset, you can safely ignore this email.\n\n"
                "\u2014 Skeddy Team"
            ),
        },
    },
    "WELCOME": {
        "en": {
            "subject": "Welcome to Skeddy",
            "body": (
                "Welcome to Skeddy!\n\n"
                "Your account is verified and {bonus_amount} bonus credits have been added to your balance.\n\n"
                "Download the Skeddy Search app for Android here:\n"
                "{search_app_url}\n\n"
                "\u2014 Skeddy Team"
            ),
        },
        "es": {
            "subject": "Bienvenido a Skeddy",
            "body": (
                "\u00a1Bienvenido a Skeddy!\n\n"
                "Tu cuenta est\u00e1 verificada y se han a\u00f1adido {bonus_amount} cr\u00e9ditos de bonificaci\u00f3n a tu saldo.\n\n"
                "Descarga la aplicaci\u00f3n Skeddy Search para Android aqu\u00ed:\n"
                "{search_app_url}\n\n"
                "\u2014 Equipo de Skeddy"
            ),
        },
    },
}


def _resolve_template(
    templates: dict[str, dict[str, dict[str, str]]],
    email_type: str,
    language: str,
) -> dict[str, str]:
    """Resolve a template by type and language with fallback to English, then to hardcoded."""
    type_templates = templates.get(email_type, {})
    template = type_templates.get(language) or type_templates.get("en")
    if template:
        return template
    # Fall back to hardcoded defaults
    fallback = _FALLBACK_TEMPLATES.get(email_type, {})
    return fallback.get(language) or fallback.get("en", {"subject": "", "body": ""})


# Per-recipient budgets: kind -> ((window seconds, max mails), ...). Requester-keyed
# rate limits do not stop many IPs or throwaway accounts from mailing one address.
# Kinds keep separate counters so a flood of one cannot block another. Reset codes
# are not budgeted: a stranger could spend that budget and block recovery.
_MAIL_BUDGETS = {
    # Welcome mail and change-email code: anyone can aim them at any address.
    "unsolicited": ((3600, 5), (86400, 10)),
    # One account can ask for only 3 codes an hour, so the owner needs few; a high
    # cap makes blocking the owner cost many throwaway register/delete cycles.
    "verification": ((3600, 15), (86400, 50)),
}


_GMAIL_DOMAINS = ("gmail.com", "googlemail.com")


def mailbox_address(email: str) -> str:
    """The mailbox an address reaches: lowercased, with any +tag dropped.

    Gmail ignores dots in the local part, and googlemail.com is the same service.
    A heuristic, not a guaranteed identity: on a server without subaddressing,
    ann+a@ and ann+b@ are two mailboxes and now share one budget and one bonus.
    The backfill migration 4d9e6f1a3b52 mirrors this in SQL: change both together.
    """
    local, at, domain = email.strip().lower().rpartition("@")
    local = local.split("+", 1)[0]
    if at and domain in _GMAIL_DOMAINS:
        return local.replace(".", "") + "@gmail.com"
    return local + at + domain


async def _recipient_over_budget(redis: Redis, to_email: str, kind: str) -> bool:
    """Count this mail against the recipient's budget; True when it must not be sent.

    Fails open: a Redis outage must not block password-reset codes.
    """
    address = mailbox_address(to_email)
    try:
        for window, limit in _MAIL_BUDGETS[kind]:
            key = f"mail_budget:{kind}:{window}:{address}"
            sent = int(await redis.incr(key))
            await redis.expire(key, window, nx=True)
            if sent > limit:
                return True
    except RedisError:
        logger.warning("Redis unavailable for mail budget, sending anyway")
    return False


_SMTP_TOTAL_TIMEOUT = 20


async def _send_email(
    to_email: str,
    subject: str,
    body: str,
    log_label: str,
    redis: Redis | None = None,
    budget: str | None = None,
) -> None:
    """Send an email via SMTP. With a budget kind, skip silently once it is spent."""
    if budget is not None and redis is None:
        logger.error("%s to %s sent without its recipient budget: no Redis", log_label, to_email)
    elif (
        budget is not None
        and redis is not None
        and await _recipient_over_budget(redis, to_email, budget)
    ):
        logger.warning("%s to %s skipped: recipient mail budget spent", log_label, to_email)
        return
    message = EmailMessage()
    message["From"] = settings.EMAIL_FROM
    message["To"] = to_email
    message["Subject"] = subject
    message.set_content(body)

    try:
        # timeout=10 limits each SMTP step; this limits the whole exchange. The
        # TimeoutError is an OSError, which every caller already handles.
        async with asyncio.timeout(_SMTP_TOTAL_TIMEOUT):
            await aiosmtplib.send(
                message,
                hostname=settings.EMAIL_HOST,
                port=settings.EMAIL_PORT,
                username=settings.EMAIL_USER,
                password=settings.EMAIL_PASSWORD,
                start_tls=True,
                timeout=10,
            )
        logger.info("%s sent to %s", log_label, to_email)
    except aiosmtplib.SMTPException:
        logger.error("Failed to send %s to %s", log_label, to_email, exc_info=True)
        raise


async def _get_templates(db: AsyncSession | None, redis: Redis | None) -> dict:
    """Load templates from DB/cache if available, otherwise use fallbacks."""
    if db is not None and redis is not None:
        try:
            from app.services.config_service import get_email_templates

            templates = await get_email_templates(db, redis)
            # The mail goes out next: do not hold a pooled connection meanwhile.
            await db.commit()
            return templates
        except (OSError, RedisError) as exc:
            logger.warning("Failed to load email templates from DB, using fallbacks: %s", exc)
    return _FALLBACK_TEMPLATES


async def _send_code_email(
    to_email: str,
    code: str,
    template_type: str,
    log_label: str,
    language: str = "en",
    db: AsyncSession | None = None,
    redis: Redis | None = None,
    budget: str | None = None,
) -> None:
    """Send a templated code email (shared logic for all code-based emails)."""
    templates = await _get_templates(db, redis)
    t = _resolve_template(templates, template_type, language)
    body = t["body"].format(code=code)
    await _send_email(to_email, t["subject"], body, log_label, redis, budget)


async def send_password_reset_code(
    to_email: str,
    code: str,
    language: str = "en",
    db: AsyncSession | None = None,
    redis: Redis | None = None,
) -> None:
    """Send a password reset email containing a verification code."""
    await _send_code_email(
        to_email, code, "PASSWORD_RESET", "Password reset code", language, db, redis
    )


async def send_email_change_code(
    to_email: str,
    code: str,
    language: str = "en",
    db: AsyncSession | None = None,
    redis: Redis | None = None,
) -> None:
    """Send a verification code for email change request."""
    # Any account can aim this at any address.
    await _send_code_email(
        to_email, code, "EMAIL_CHANGE", "Email change code", language, db, redis, "unsolicited"
    )


async def send_verification_code(
    to_email: str,
    code: str,
    language: str = "en",
    db: AsyncSession | None = None,
    redis: Redis | None = None,
) -> None:
    """Send an email verification code after registration."""
    # Register/delete loops can aim this at any address; own budget so an
    # unsolicited flood cannot block the owner's code.
    await _send_code_email(
        to_email, code, "VERIFICATION", "Verification code", language, db, redis, "verification"
    )


async def send_welcome_email(
    to_email: str,
    language: str = "en",
    db: AsyncSession | None = None,
    redis: Redis | None = None,
) -> None:
    """Send a welcome email after first email verification.

    Renders the WELCOME template with the search app download URL and the
    registration bonus amount. Bonus is read from app config when both db and
    redis are provided; otherwise falls back to DEFAULT_REGISTRATION_BONUS_CREDITS.
    """
    if db is not None and redis is not None:
        try:
            bonus_amount = await get_registration_bonus_credits(db, redis)
        # Bonus lookup can fail via DB or Redis; must not block the welcome email.
        except (SQLAlchemyError, RedisError):
            logger.warning(
                "Failed to read registration bonus for welcome email, using default",
                exc_info=True,
            )
            bonus_amount = DEFAULT_REGISTRATION_BONUS_CREDITS
    else:
        bonus_amount = DEFAULT_REGISTRATION_BONUS_CREDITS

    templates = await _get_templates(db, redis)
    t = _resolve_template(templates, "WELCOME", language)
    body = t["body"].format(
        search_app_url=settings.SEARCH_APP_UPDATE_URL,
        bonus_amount=bonus_amount,
    )
    await _send_email(to_email, t["subject"], body, "Welcome email", redis, "unsolicited")
