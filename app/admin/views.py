"""ModelAdmin views for SQLAdmin panel."""
# mypy: disable-error-code="dict-item,call-overload"

import json
import logging
from datetime import datetime
from typing import Any, ClassVar

from markupsafe import Markup
from pydantic import BaseModel
from redis.exceptions import RedisError
from sqlalchemy.ext.asyncio import async_object_session
from starlette.requests import Request
from wtforms import Form, PasswordField, TextAreaField

from app.admin.csv_export import SafeCsvModelView
from app.models.accept_failure import AcceptFailure
from app.models.app_config import AppConfig
from app.models.legacy_credit import LegacyCredit
from app.models.paired_device import PairedDevice
from app.models.refresh_token import RefreshToken
from app.models.ride import Ride
from app.models.search_filters import SearchFilters
from app.models.search_status import SearchStatus
from app.models.user import User


def _format_datetime(model: Any, name: str) -> str:
    """Format datetime columns as 'YYYY-MM-DD HH:MM:SS'."""
    val = getattr(model, name, None)
    if isinstance(val, datetime):
        return val.strftime("%Y-%m-%d %H:%M:%S")
    return str(val) if val is not None else ""


def _format_user_email(model: Any, name: str) -> Markup:
    """Display user email instead of user_id."""
    user = getattr(model, "user", None)
    if user and hasattr(user, "email"):
        return Markup(f"{user.email}")
    user_id = getattr(model, "user_id", None)
    return Markup(f"{user_id}") if user_id else Markup("")


logger = logging.getLogger(__name__)
audit_logger = logging.getLogger("audit.admin")

# AppConfig keys that store JSON and require Pydantic validation on save.
_JSON_VALIDATORS: dict[str, type[BaseModel]] = {}


def _get_json_validators() -> dict[str, type[BaseModel]]:
    """Lazy-load Pydantic validators to avoid circular imports."""
    if not _JSON_VALIDATORS:
        from app.schemas.billing_config import (
            CreditProductsConfig,
            RideCreditTiersConfig,
        )

        _JSON_VALIDATORS.update(
            {
                "credit_products": CreditProductsConfig,
                "ride_credit_tiers": RideCreditTiersConfig,
            }
        )
    return _JSON_VALIDATORS


class AppConfigAdmin(SafeCsvModelView, model=AppConfig):
    """Admin view for AppConfig model with JSON validation."""

    name = "App Config"
    name_plural = "App Configs"
    icon = "fa-solid fa-gear"

    column_list: ClassVar = [AppConfig.key, AppConfig.value, AppConfig.updated_at]
    column_sortable_list: ClassVar = [AppConfig.key, AppConfig.updated_at]
    column_formatters: ClassVar = {AppConfig.updated_at: _format_datetime}

    # Use TextAreaField for 'value' so multiline JSON is easy to edit
    form_overrides: ClassVar = {"value": TextAreaField}
    form_widget_args: ClassVar = {
        "value": {"rows": 6},
    }

    can_create = True
    can_edit = True
    can_delete = False

    async def on_model_change(
        self, data: dict[str, Any], model: AppConfig, is_created: bool, request: Request
    ) -> None:
        """Validate JSON config values via Pydantic before saving."""
        validators = _get_json_validators()
        schema_cls = validators.get(model.key)
        if schema_cls is None:
            return

        raw_value = model.value
        try:
            parsed = json.loads(raw_value)
        except (json.JSONDecodeError, TypeError) as exc:
            raise ValueError(f"Invalid JSON for '{model.key}': {exc}") from exc

        try:
            schema_cls.model_validate(parsed)
        except (ValueError, TypeError) as exc:
            raise ValueError(f"Validation failed for '{model.key}': {exc}") from exc

    async def after_model_change(
        self, data: dict[str, Any], model: AppConfig, is_created: bool, request: Request
    ) -> None:
        """Invalidate Redis and in-memory cache after config create/update."""
        action = "created" if is_created else "updated"
        audit_logger.info(
            "Admin config %s: %s",
            action,
            model.key,
            extra={"action": action, "config_key": model.key},
        )
        from app.redis import redis_client
        from app.services.config_service import invalidate_config

        try:
            if redis_client is not None:
                await invalidate_config(model.key, redis_client)
        except (RedisError, OSError):
            logger.warning("Cache invalidation failed for key %s", model.key, exc_info=True)


class UserAdmin(SafeCsvModelView, model=User):
    """Admin view for User model."""

    name = "User"
    name_plural = "Users"
    icon = "fa-solid fa-user"

    # Columns to display in list view (sensitive fields excluded)
    column_list: ClassVar = [User.email, User.phone_number, User.created_at]
    column_formatters: ClassVar = {User.created_at: _format_datetime}

    column_searchable_list: ClassVar = [User.email, User.phone_number]
    column_sortable_list: ClassVar = [User.email, User.created_at]

    # Default sort order (newest first)
    column_default_sort: ClassVar = [(User.created_at, True)]

    # Hide sensitive fields, and collections that sqladmin would load whole
    column_details_exclude_list: ClassVar = [
        User.password_hash,
        User.fcm_token,
        User.refresh_tokens,
        User.rides,
        User.accept_failures,
        User.credit_transactions,
        User.purchase_orders,
        User.manual_rides,
    ]

    # Exclude sensitive/complex fields from edit form
    form_excluded_columns: ClassVar = [
        User.password_hash,
        # Set only by set_password: a form round-trip has second precision and
        # would move the revocation point back.
        User.password_changed_at,
        User.fcm_token,
        User.refresh_tokens,
        User.paired_device,
        User.search_filters,
        User.search_status,
        User.rides,
        User.accept_failures,
        User.manual_rides,
        User.credit_balance,
        User.credit_transactions,
        User.purchase_orders,
    ]

    # Allow creating users via admin panel
    can_create = True
    can_delete = True
    can_edit = True

    async def scaffold_form(self, rules: list[str] | None = None) -> type[Form]:
        """Add a Password field to the generated form."""
        form = await super().scaffold_form(rules)
        form.password = PasswordField("Password")
        return form

    async def on_model_change(
        self, data: dict[str, Any], model: User, is_created: bool, request: Request
    ) -> None:
        """Hash password on create; allow optional password update on edit.

        ``password`` is a virtual form field (added in ``scaffold_form``) with no
        matching column on ``User``. It must be popped out of ``data`` here so it
        never reaches sqladmin's column-mapping step, which would otherwise do
        ``mapper.columns.get("password")`` -> ``None`` and crash on
        ``column.nullable`` (AttributeError) when the field is submitted blank.
        """
        from app.services.auth_service import hash_password, set_password

        password = data.pop("password", None)
        if data.get("email"):
            data["email"] = data["email"].strip().lower()  # ck_users_email_lowercase
        if is_created:
            if not password:
                raise ValueError("Password is required when creating a user.")
            model.password_hash = hash_password(password)
        elif password:
            session = async_object_session(model)
            if session is None:
                raise ValueError("User is not attached to a session.")
            # Same revocation as the user-facing doors, in sqladmin's transaction.
            await set_password(session, model, hash_password(password))

        action = "created" if is_created else "updated"
        audit_logger.info(
            "Admin user %s: %s",
            action,
            model.email,
            extra={"action": action, "email": model.email},
        )

    async def before_model_delete(self, model: User, request: Request) -> None:
        """Drop email-keyed Redis state so a future user re-registering with the
        same email doesn't inherit a partial login-attempts counter or an
        active password-reset code.

        DB-side cascades cover everything keyed by user_id; this hook covers
        the Redis keys keyed by *email* (login_attempts:{email},
        reset_code:{email} and its attempt counter). Best-effort: Redis outage must not block delete.
        """
        # Late import + module-attribute access so a live monkeypatch (tests)
        # or a runtime redis_client swap is honored — mirrors PR #65.
        import app.redis as redis_mod

        if redis_mod.redis_client is None:
            return
        try:
            await redis_mod.redis_client.delete(
                f"login_attempts:{model.email}",
                f"reset_code:{model.email}",
                f"reset_code:{model.email}:attempts",
            )
        except RedisError:
            logger.warning(
                "Failed to clean email-keyed Redis state for deleted user %s",
                model.id,
                exc_info=True,
            )

    async def after_model_delete(self, model: User, request: Request) -> None:
        audit_logger.info(
            "Admin user deleted: %s",
            model.email,
            extra={"action": "deleted", "email": model.email, "user_id": str(model.id)},
        )


class PairedDeviceAdmin(SafeCsvModelView, model=PairedDevice):
    """Admin view for PairedDevice model."""

    name = "Paired Device"
    name_plural = "Paired Devices"
    icon = "fa-solid fa-mobile"

    column_list: ClassVar = [
        "user",
        PairedDevice.device_id,
        PairedDevice.registered_at,
        PairedDevice.last_ping_at,
        PairedDevice.timezone,
    ]
    column_formatters: ClassVar = {
        "user": _format_user_email,
        PairedDevice.registered_at: _format_datetime,
        PairedDevice.last_ping_at: _format_datetime,
    }
    column_labels: ClassVar = {"user": "User Email"}

    column_searchable_list: ClassVar = [PairedDevice.device_id, User.email]

    column_sortable_list: ClassVar = [PairedDevice.registered_at, PairedDevice.last_ping_at]

    # Hide sensitive token hash from details view
    column_details_exclude_list: ClassVar = [PairedDevice.device_token_hash]

    form_excluded_columns: ClassVar = [PairedDevice.device_token_hash]

    # Allow creating paired devices via admin panel
    can_create = True
    can_edit = True
    can_delete = True

    async def after_model_change(
        self, data: dict[str, Any], model: PairedDevice, is_created: bool, request: Request
    ) -> None:
        action = "created" if is_created else "updated"
        audit_logger.info(
            "Admin paired device %s: %s",
            action,
            model.device_id,
            extra={"action": action, "device_id": model.device_id, "user_id": str(model.user_id)},
        )

    async def after_model_delete(self, model: PairedDevice, request: Request) -> None:
        audit_logger.info(
            "Admin paired device deleted: %s",
            model.device_id,
            extra={
                "action": "deleted",
                "device_id": model.device_id,
                "user_id": str(model.user_id),
            },
        )


class SearchFiltersAdmin(SafeCsvModelView, model=SearchFilters):
    """Admin view for SearchFilters model."""

    name = "Search Filter"
    name_plural = "Search Filters"
    icon = "fa-solid fa-filter"

    column_list: ClassVar = [
        "user",
        SearchFilters.min_price,
        SearchFilters.start_time,
        SearchFilters.working_time,
        SearchFilters.working_days,
    ]
    column_formatters: ClassVar = {"user": _format_user_email}
    column_labels: ClassVar = {"user": "User Email"}

    column_sortable_list: ClassVar = [SearchFilters.min_price, SearchFilters.working_time]


class SearchStatusAdmin(SafeCsvModelView, model=SearchStatus):
    """Admin view for SearchStatus model."""

    name = "Search Status"
    name_plural = "Search Statuses"
    icon = "fa-solid fa-toggle-on"

    column_list: ClassVar = [
        "user",
        SearchStatus.is_active,
        SearchStatus.updated_at,
    ]
    column_formatters: ClassVar = {
        "user": _format_user_email,
        SearchStatus.updated_at: _format_datetime,
    }
    column_labels: ClassVar = {"user": "User Email"}

    column_sortable_list: ClassVar = [SearchStatus.is_active, SearchStatus.updated_at]


class RideAdmin(SafeCsvModelView, model=Ride):
    """Admin view for Ride model."""

    name = "Ride"
    name_plural = "Rides"
    icon = "fa-solid fa-car"

    column_list: ClassVar = [
        "user",
        Ride.event_type,
        Ride.idempotency_key,
        Ride.created_at,
    ]
    column_formatters: ClassVar = {
        "user": _format_user_email,
        Ride.created_at: _format_datetime,
    }
    column_labels: ClassVar = {"user": "User Email"}

    column_searchable_list: ClassVar = [Ride.idempotency_key, Ride.event_type, User.email]

    column_sortable_list: ClassVar = [Ride.created_at, Ride.event_type]

    column_default_sort: ClassVar = [(Ride.created_at, True)]

    can_create = True
    can_edit = True
    can_delete = True

    async def after_model_change(
        self, data: dict[str, Any], model: Ride, is_created: bool, request: Request
    ) -> None:
        action = "created" if is_created else "updated"
        audit_logger.info(
            "Admin ride %s: %s",
            action,
            model.id,
            extra={"action": action, "ride_id": str(model.id), "user_id": str(model.user_id)},
        )

    async def after_model_delete(self, model: Ride, request: Request) -> None:
        audit_logger.info(
            "Admin ride deleted: %s",
            model.id,
            extra={"action": "deleted", "ride_id": str(model.id), "user_id": str(model.user_id)},
        )


class AcceptFailureAdmin(SafeCsvModelView, model=AcceptFailure):
    """Admin view for AcceptFailure model."""

    name = "Accept Failure"
    name_plural = "Accept Failures"
    icon = "fa-solid fa-exclamation-triangle"

    column_list: ClassVar = [
        "user",
        AcceptFailure.reason,
        AcceptFailure.ride_price,
        AcceptFailure.reported_at,
    ]
    column_formatters: ClassVar = {
        "user": _format_user_email,
        AcceptFailure.reported_at: _format_datetime,
    }
    column_labels: ClassVar = {"user": "User Email"}

    column_searchable_list: ClassVar = [AcceptFailure.reason, User.email]

    column_sortable_list: ClassVar = [AcceptFailure.reported_at, AcceptFailure.ride_price]

    column_default_sort: ClassVar = [(AcceptFailure.reported_at, True)]

    # Failures are created via API
    can_create = False
    can_edit = True
    can_delete = True

    async def after_model_change(
        self, data: dict[str, Any], model: AcceptFailure, is_created: bool, request: Request
    ) -> None:
        audit_logger.info(
            "Admin accept failure updated: %s",
            model.id,
            extra={
                "action": "updated",
                "failure_id": str(model.id),
                "user_id": str(model.user_id),
            },
        )

    async def after_model_delete(self, model: AcceptFailure, request: Request) -> None:
        audit_logger.info(
            "Admin accept failure deleted: %s",
            model.id,
            extra={
                "action": "deleted",
                "failure_id": str(model.id),
                "user_id": str(model.user_id),
            },
        )


class RefreshTokenAdmin(SafeCsvModelView, model=RefreshToken):
    """Admin view for RefreshToken model."""

    name = "Refresh Token"
    name_plural = "Refresh Tokens"
    icon = "fa-solid fa-key"

    column_list: ClassVar = [
        "user",
        RefreshToken.created_at,
        RefreshToken.expires_at,
    ]
    column_formatters: ClassVar = {
        "user": _format_user_email,
        RefreshToken.created_at: _format_datetime,
        RefreshToken.expires_at: _format_datetime,
    }
    column_labels: ClassVar = {"user": "User Email"}

    column_sortable_list: ClassVar = [RefreshToken.created_at, RefreshToken.expires_at]

    # Hide token hash from details view
    column_details_exclude_list: ClassVar = [RefreshToken.token_hash]

    form_excluded_columns: ClassVar = [RefreshToken.token_hash]

    # Tokens are created via API
    can_create = False
    can_edit = False
    can_delete = True

    async def after_model_delete(self, model: RefreshToken, request: Request) -> None:
        audit_logger.info(
            "Admin refresh token deleted: user=%s",
            model.user_id,
            extra={"action": "deleted", "user_id": str(model.user_id)},
        )


class LegacyCreditAdmin(SafeCsvModelView, model=LegacyCredit):
    """Admin view for legacy credit records imported from the old system."""

    name = "Legacy Credit"
    name_plural = "Legacy Credits"
    icon = "fa-solid fa-clock-rotate-left"

    column_list: ClassVar = [
        LegacyCredit.old_user_id,
        LegacyCredit.phone_number,
        LegacyCredit.license_number,
        LegacyCredit.name,
        LegacyCredit.balance,
        LegacyCredit.claimed_at,
        LegacyCredit.imported_at,
    ]

    column_searchable_list: ClassVar = [
        LegacyCredit.phone_number,
        LegacyCredit.license_number,
        LegacyCredit.name,
        LegacyCredit.email,
    ]

    column_formatters: ClassVar = {
        LegacyCredit.claimed_at: _format_datetime,
        LegacyCredit.imported_at: _format_datetime,
    }

    column_sortable_list: ClassVar = [
        LegacyCredit.balance,
        LegacyCredit.claimed_at,
        LegacyCredit.imported_at,
    ]

    column_default_sort: ClassVar = [(LegacyCredit.balance, True)]

    # Data is managed by import script and claim logic
    can_create = False
    can_edit = False
    can_delete = False
