import uuid
from datetime import datetime
from decimal import Decimal

from sqlalchemy import CheckConstraint, DateTime, ForeignKey, Index, Numeric, String, func
from sqlalchemy.dialects.postgresql import UUID
from sqlalchemy.orm import Mapped, mapped_column, relationship

from app.database import Base


class ManualRide(Base):
    """A ride the driver logged by hand in the Main App.

    Kept apart from ``rides``: no credits are charged and Search never verifies it.
    """

    __tablename__ = "manual_rides"

    id: Mapped[uuid.UUID] = mapped_column(UUID(as_uuid=True), primary_key=True, default=uuid.uuid4)
    user_id: Mapped[uuid.UUID] = mapped_column(
        UUID(as_uuid=True), ForeignKey("users.id", ondelete="CASCADE"), nullable=False
    )
    pickup_time: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)
    online_time: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)
    pickup_address: Mapped[str] = mapped_column(String(255), nullable=False)
    dropoff_address: Mapped[str] = mapped_column(String(255), nullable=False)
    cost: Mapped[Decimal] = mapped_column(Numeric(8, 2), nullable=False)
    currency: Mapped[str] = mapped_column(String(4), nullable=False, server_default="USD")
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), server_default=func.now(), nullable=False
    )

    user = relationship("User", back_populates="manual_rides")

    __table_args__ = (
        # Account deletion cascades through user_id.
        Index("idx_manual_rides_user_id", "user_id"),
        # GET /demo/rides lists every user's rides by pickup time.
        Index("idx_manual_rides_pickup_time", pickup_time.desc()),
        CheckConstraint("cost > 0", name="ck_manual_rides_cost_positive"),
    )
