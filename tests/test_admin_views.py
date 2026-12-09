"""Integration tests for Admin ModelAdmin views."""

import uuid
from unittest.mock import AsyncMock

import pytest
from redis.exceptions import RedisError

from app.admin.views import (
    AcceptFailureAdmin,
    PairedDeviceAdmin,
    RefreshTokenAdmin,
    RideAdmin,
    SearchFiltersAdmin,
    SearchStatusAdmin,
    UserAdmin,
)
from app.models.user import User


class TestUserAdmin:
    """Tests for UserAdmin ModelView configuration."""

    def test_sensitive_columns_not_in_column_list(self):
        """Test that password_hash and fcm_token are not in column_list."""
        # column_list should NOT contain sensitive fields
        sensitive_fields = {"password_hash", "fcm_token"}
        column_fields = {field.key for field in UserAdmin.column_list}

        assert not sensitive_fields.intersection(column_fields)

    def test_sensitive_columns_excluded_from_details(self):
        """Test that password_hash and fcm_token are excluded from details view."""
        sensitive_fields = {"password_hash", "fcm_token"}
        excluded_fields = {field.key for field in UserAdmin.column_details_exclude_list}

        assert sensitive_fields.issubset(excluded_fields)

    def test_can_create_is_true(self):
        """Test that UserAdmin has can_create=True (admin can create users)."""
        assert UserAdmin.can_create is True

    def test_form_excludes_sensitive_and_relationship_columns(self):
        """Test that form_excluded_columns prevents editing sensitive fields and relationships."""
        excluded = {field.key for field in UserAdmin.form_excluded_columns}

        # Sensitive fields
        assert "password_hash" in excluded
        assert "fcm_token" in excluded

        # Relationships (complex objects)
        assert "refresh_tokens" in excluded
        assert "paired_device" in excluded
        assert "search_filters" in excluded
        assert "search_status" in excluded
        assert "rides" in excluded
        assert "accept_failures" in excluded

    @pytest.mark.asyncio
    async def test_before_model_delete_clears_email_keyed_redis_keys(self, monkeypatch):
        """Deleting a user from admin must drop login_attempts:{email} and
        reset_code:{email} so a re-registered user with the same email starts clean.
        """
        import app.redis as redis_mod

        mock_redis = AsyncMock()
        monkeypatch.setattr(redis_mod, "redis_client", mock_redis)

        user = User(id=uuid.uuid4(), email="gone@example.com", password_hash="x")
        view = UserAdmin()
        await view.before_model_delete(user, request=None)

        mock_redis.delete.assert_awaited_once_with(
            "login_attempts:gone@example.com",
            "reset_code:gone@example.com",
            "reset_code:gone@example.com:attempts",
        )

    @pytest.mark.asyncio
    async def test_before_model_delete_survives_redis_error(self, monkeypatch):
        """A Redis outage must not block the DB DELETE."""
        import app.redis as redis_mod

        mock_redis = AsyncMock()
        mock_redis.delete.side_effect = RedisError("boom")
        monkeypatch.setattr(redis_mod, "redis_client", mock_redis)

        user = User(id=uuid.uuid4(), email="gone@example.com", password_hash="x")
        view = UserAdmin()
        # Must NOT raise — admin delete continues even if cleanup fails.
        await view.before_model_delete(user, request=None)

    @pytest.mark.asyncio
    async def test_before_model_delete_noop_when_redis_uninitialized(self, monkeypatch):
        """If app.redis.redis_client is None (early boot), skip silently."""
        import app.redis as redis_mod

        monkeypatch.setattr(redis_mod, "redis_client", None)

        user = User(id=uuid.uuid4(), email="gone@example.com", password_hash="x")
        view = UserAdmin()
        # Must not raise.
        await view.before_model_delete(user, request=None)

    # ------------------------------------------------------------------
    # on_model_change — virtual `password` field handling.
    #
    # Regression for the production Sentry 500 when editing a user:
    #   AttributeError: 'NoneType' object has no attribute 'nullable'
    #   sqladmin/_queries.py::_set_attributes_async -> `column.nullable`
    #
    # scaffold_form() adds a `password` field that is NOT a mapped column
    # (the real column is `password_hash`). When the edit form is submitted
    # with the password left blank, sqladmin iterates the submitted data,
    # looks up a column named "password" (-> None) and crashes on
    # `column.nullable`. on_model_change must strip the virtual field from
    # `data` before it reaches that column-mapping step.
    # ------------------------------------------------------------------

    @pytest.mark.asyncio
    async def test_on_model_change_edit_blank_password_strips_virtual_field(self):
        """Editing with a blank password removes the virtual 'password' key from
        `data` and leaves the stored hash untouched."""
        view = UserAdmin()
        user = User(id=uuid.uuid4(), email="edit@example.com", password_hash="existing-hash")
        data = {"email": "edit@example.com", "password": ""}

        await view.on_model_change(data, user, is_created=False, request=None)

        # Virtual field must not leak into the column-mapped data dict.
        assert "password" not in data
        # Blank password on edit must NOT change the stored hash.
        assert user.password_hash == "existing-hash"

    @pytest.mark.asyncio
    async def test_on_model_change_edit_new_password_hashes_and_strips(self, db_session):
        """Providing a new password on edit hashes it into password_hash, stamps
        password_changed_at and still strips the virtual 'password' key from data."""
        from app.services.auth_service import verify_password

        view = UserAdmin()
        user = User(id=uuid.uuid4(), email="edit@example.com", password_hash="old-hash")
        db_session.add(user)
        await db_session.flush()
        data = {"email": "edit@example.com", "password": "new-secret-123"}

        await view.on_model_change(data, user, is_created=False, request=None)

        assert "password" not in data
        assert verify_password("new-secret-123", user.password_hash)
        assert user.password_changed_at is not None
        assert "password_changed_at" not in data

    def test_password_changed_at_is_not_editable(self):
        """Only set_password writes it: a form round-trip would truncate it to seconds."""
        assert User.password_changed_at in UserAdmin.form_excluded_columns

    @pytest.mark.asyncio
    async def test_on_model_change_create_hashes_and_strips_password(self):
        """Creating a user hashes the password into password_hash and strips the
        virtual 'password' key so it never reaches the column mapper."""
        from app.services.auth_service import verify_password

        view = UserAdmin()
        user = User(id=uuid.uuid4(), email="new@example.com")
        data = {"email": "new@example.com", "password": "secret-123"}

        await view.on_model_change(data, user, is_created=True, request=None)

        assert "password" not in data
        assert verify_password("secret-123", user.password_hash)

    @pytest.mark.asyncio
    async def test_on_model_change_leaves_no_unmapped_keys(self):
        """Reproduces the production crash condition: after on_model_change, every
        key left in `data` must resolve to a real mapped column or relationship.

        sqladmin's _set_attributes_async does ``column = mapper.columns.get(key)``
        and then ``column.nullable``; any key that is neither a column nor a
        relationship makes ``column`` None and raises
        ``AttributeError: 'NoneType' object has no attribute 'nullable'``.
        The virtual ``password`` field is exactly such a key.
        """
        from sqlalchemy import inspect as sa_inspect

        mapper = sa_inspect(User)
        mapped_keys = set(mapper.columns.keys()) | set(mapper.relationships.keys())

        view = UserAdmin()
        user = User(id=uuid.uuid4(), email="edit@example.com", password_hash="h")
        data = {"email": "edit@example.com", "password": ""}

        await view.on_model_change(data, user, is_created=False, request=None)

        unmapped = set(data) - mapped_keys
        assert not unmapped, f"unmapped form keys would crash sqladmin: {unmapped}"


class TestPairedDeviceAdmin:
    """Tests for PairedDeviceAdmin ModelView configuration."""

    def test_sensitive_columns_not_in_column_list(self):
        """Test that device_token_hash is not in column_list."""
        sensitive_fields = {"device_token_hash"}
        column_fields = {
            col if isinstance(col, str) else col.key for col in PairedDeviceAdmin.column_list
        }

        assert not sensitive_fields.intersection(column_fields)

    def test_sensitive_columns_excluded_from_details(self):
        """Test that device_token_hash is excluded from details view."""
        sensitive_fields = {"device_token_hash"}
        excluded_fields = {
            col if isinstance(col, str) else col.key
            for col in PairedDeviceAdmin.column_details_exclude_list
        }

        assert sensitive_fields.issubset(excluded_fields)

    def test_can_create_is_true(self):
        """Test that PairedDeviceAdmin has can_create=True."""
        assert PairedDeviceAdmin.can_create is True

    def test_form_excludes_sensitive_columns(self):
        """Test that form_excluded_columns prevents editing device_token_hash."""
        excluded = {field.key for field in PairedDeviceAdmin.form_excluded_columns}

        assert "device_token_hash" in excluded


class TestRefreshTokenAdmin:
    """Tests for RefreshTokenAdmin ModelView configuration."""

    def test_sensitive_columns_not_in_column_list(self):
        """Test that token_hash is not in column_list."""
        sensitive_fields = {"token_hash"}
        column_fields = {
            col if isinstance(col, str) else col.key for col in RefreshTokenAdmin.column_list
        }

        assert not sensitive_fields.intersection(column_fields)

    def test_sensitive_columns_excluded_from_details(self):
        """Test that token_hash is excluded from details view."""
        sensitive_fields = {"token_hash"}
        excluded_fields = {field.key for field in RefreshTokenAdmin.column_details_exclude_list}

        assert sensitive_fields.issubset(excluded_fields)

    def test_can_create_is_false(self):
        """Test that RefreshTokenAdmin has can_create=False."""
        assert RefreshTokenAdmin.can_create is False

    def test_can_edit_is_false(self):
        """Test that RefreshTokenAdmin has can_edit=False."""
        assert RefreshTokenAdmin.can_edit is False

    def test_form_excludes_sensitive_columns(self):
        """Test that form_excluded_columns prevents editing token_hash."""
        excluded = {field.key for field in RefreshTokenAdmin.form_excluded_columns}

        assert "token_hash" in excluded


class TestRideAdmin:
    """Tests for RideAdmin ModelView configuration."""

    def test_can_create_is_true(self):
        """Test that RideAdmin allows creation via admin."""
        assert RideAdmin.can_create is True


class TestAcceptFailureAdmin:
    """Tests for AcceptFailureAdmin ModelView configuration."""

    def test_can_create_is_false(self):
        """Test that AcceptFailureAdmin has can_create=False."""
        assert AcceptFailureAdmin.can_create is False


class TestModelAdminViewsRegistration:
    """Tests for ModelAdmin views registration."""

    @pytest.mark.parametrize(
        "view_class",
        [
            UserAdmin,
            PairedDeviceAdmin,
            SearchFiltersAdmin,
            SearchStatusAdmin,
            RideAdmin,
            AcceptFailureAdmin,
            RefreshTokenAdmin,
        ],
    )
    def test_view_has_required_attributes(self, view_class):
        """Test that all ModelAdmin views have required configuration attributes."""
        assert hasattr(view_class, "name")
        assert hasattr(view_class, "name_plural")
        assert hasattr(view_class, "icon")
        assert hasattr(view_class, "column_list")
        assert hasattr(view_class, "can_create")
        assert hasattr(view_class, "can_delete")

    def test_all_views_are_unique(self):
        """Test that all views have unique names."""
        views = [
            UserAdmin,
            PairedDeviceAdmin,
            SearchFiltersAdmin,
            SearchStatusAdmin,
            RideAdmin,
            AcceptFailureAdmin,
            RefreshTokenAdmin,
        ]

        names = [view.name for view in views]
        assert len(names) == len(set(names)), "View names must be unique"
