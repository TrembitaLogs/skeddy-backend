import uuid
from datetime import datetime

from sqlalchemy import Boolean, CheckConstraint, DateTime, Integer, String, func
from sqlalchemy.dialects.postgresql import UUID
from sqlalchemy.orm import Mapped, mapped_column, relationship

from app.database import Base


class User(Base):
    """User account model."""

    __tablename__ = "users"
    # Every path stores lowercase (schemas, admin form); this catches any other.
    __table_args__ = (CheckConstraint("email = lower(email)", name="ck_users_email_lowercase"),)

    id: Mapped[uuid.UUID] = mapped_column(UUID(as_uuid=True), primary_key=True, default=uuid.uuid4)
    email: Mapped[str] = mapped_column(String(255), unique=True, nullable=False)
    password_hash: Mapped[str] = mapped_column(String(255), nullable=False)
    phone_number: Mapped[str | None] = mapped_column(String(20), unique=True, nullable=True)
    legacy_user_id: Mapped[int | None] = mapped_column(Integer, nullable=True)
    email_verified: Mapped[bool] = mapped_column(Boolean, default=False)
    fcm_token: Mapped[str | None] = mapped_column(String(500), nullable=True)
    language: Mapped[str] = mapped_column(String(10), nullable=False, server_default="en")
    password_changed_at: Mapped[datetime | None] = mapped_column(
        DateTime(timezone=True), nullable=True
    )
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), server_default=func.now()
    )

    # passive_deletes: the FK's ON DELETE CASCADE removes the rows. Without it the
    # ORM first loads every one of them into memory when the account is deleted.
    refresh_tokens = relationship(
        "RefreshToken", back_populates="user", cascade="all, delete-orphan", passive_deletes=True
    )
    paired_device = relationship(
        "PairedDevice",
        back_populates="user",
        uselist=False,
        cascade="all, delete-orphan",
    )
    search_filters = relationship(
        "SearchFilters",
        back_populates="user",
        uselist=False,
        cascade="all, delete-orphan",
    )
    search_status = relationship(
        "SearchStatus",
        back_populates="user",
        uselist=False,
        cascade="all, delete-orphan",
    )
    rides = relationship(
        "Ride", back_populates="user", cascade="all, delete-orphan", passive_deletes=True
    )
    accept_failures = relationship(
        "AcceptFailure", back_populates="user", cascade="all, delete-orphan", passive_deletes=True
    )
    credit_balance = relationship(
        "CreditBalance",
        back_populates="user",
        uselist=False,
        cascade="all, delete-orphan",
    )
    credit_transactions = relationship(
        "CreditTransaction", back_populates="user", passive_deletes=True
    )
    purchase_orders = relationship("PurchaseOrder", back_populates="user", passive_deletes=True)
    manual_rides = relationship(
        "ManualRide", back_populates="user", cascade="all, delete-orphan", passive_deletes=True
    )

    def __str__(self) -> str:
        return self.email
