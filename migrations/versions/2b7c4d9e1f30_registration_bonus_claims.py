"""registration bonus claims keyed on email hash

Revision ID: 2b7c4d9e1f30
Revises: 1f5a013c9ea1
Create Date: 2026-12-09 22:00:00.000000

"""
from typing import Sequence, Union

from alembic import op
import sqlalchemy as sa


# revision identifiers, used by Alembic.
revision: str = "2b7c4d9e1f30"
down_revision: str = "1f5a013c9ea1"
branch_labels: Union[str, Sequence[str], None] = None
depends_on: Union[str, Sequence[str], None] = None


def upgrade() -> None:
    op.create_table(
        "registration_bonus_claims",
        sa.Column("email_hash", sa.String(length=64), primary_key=True),
        sa.Column(
            "created_at",
            sa.DateTime(timezone=True),
            server_default=sa.text("now()"),
            nullable=False,
        ),
    )
    # Backfill live accounts that already got the bonus. Accounts deleted
    # before this migration kept no email, so they cannot be backfilled.
    op.execute(
        """
        INSERT INTO registration_bonus_claims (email_hash)
        SELECT DISTINCT encode(sha256(convert_to(lower(trim(u.email)), 'UTF8')), 'hex')
        FROM credit_transactions ct
        JOIN users u ON u.id = ct.user_id
        WHERE ct.type = 'REGISTRATION_BONUS'
        ON CONFLICT DO NOTHING
        """
    )


def downgrade() -> None:
    op.drop_table("registration_bonus_claims")
