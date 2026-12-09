from datetime import datetime

from sqlalchemy import DateTime, String, func
from sqlalchemy.orm import Mapped, mapped_column

from app.database import Base


class RegistrationBonusClaim(Base):
    """Email addresses that already received the registration bonus.

    Keyed on a hash of the normalized address with no FK to users, so the claim
    outlives account deletion and email changes.
    """

    __tablename__ = "registration_bonus_claims"

    email_hash: Mapped[str] = mapped_column(String(64), primary_key=True)
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), server_default=func.now(), nullable=False
    )
