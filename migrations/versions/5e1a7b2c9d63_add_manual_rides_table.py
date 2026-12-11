"""add manual_rides table

Revision ID: 5e1a7b2c9d63
Revises: 4d9e6f1a3b52
Create Date: 2026-12-11 12:00:00.000000

"""

from typing import Sequence, Union

from alembic import op
import sqlalchemy as sa
from sqlalchemy.dialects import postgresql


# revision identifiers, used by Alembic.
revision: str = "5e1a7b2c9d63"
down_revision: str = "4d9e6f1a3b52"
branch_labels: Union[str, Sequence[str], None] = None
depends_on: Union[str, Sequence[str], None] = None


def upgrade() -> None:
    op.create_table(
        "manual_rides",
        sa.Column("id", postgresql.UUID(as_uuid=True), primary_key=True),
        sa.Column(
            "user_id",
            postgresql.UUID(as_uuid=True),
            sa.ForeignKey("users.id", ondelete="CASCADE"),
            nullable=False,
        ),
        sa.Column("pickup_time", sa.DateTime(timezone=True), nullable=False),
        sa.Column("online_time", sa.DateTime(timezone=True), nullable=False),
        sa.Column("pickup_address", sa.String(255), nullable=False),
        sa.Column("dropoff_address", sa.String(255), nullable=False),
        sa.Column("cost", sa.Numeric(8, 2), nullable=False),
        sa.Column("currency", sa.String(4), server_default="USD", nullable=False),
        sa.Column(
            "created_at", sa.DateTime(timezone=True), server_default=sa.func.now(), nullable=False
        ),
        sa.CheckConstraint("cost > 0", name="ck_manual_rides_cost_positive"),
    )
    op.create_index("idx_manual_rides_user_id", "manual_rides", ["user_id"])
    op.create_index("idx_manual_rides_pickup_time", "manual_rides", [sa.text("pickup_time DESC")])


def downgrade() -> None:
    op.drop_index("idx_manual_rides_pickup_time", table_name="manual_rides")
    op.drop_index("idx_manual_rides_user_id", table_name="manual_rides")
    op.drop_table("manual_rides")
