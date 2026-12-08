"""unique legacy import per user

Revision ID: 1f5a013c9ea1
Revises: abc2e9943440
Create Date: 2026-12-08 13:00:00.000000

"""
from typing import Sequence, Union

from alembic import op
import sqlalchemy as sa


# revision identifiers, used by Alembic.
revision: str = "1f5a013c9ea1"
down_revision: str = "abc2e9943440"
branch_labels: Union[str, Sequence[str], None] = None
depends_on: Union[str, Sequence[str], None] = None


def upgrade() -> None:
    op.create_index(
        "uq_credit_transactions_legacy_import_user",
        "credit_transactions",
        ["user_id"],
        unique=True,
        postgresql_where=sa.text("type = 'LEGACY_IMPORT'"),
    )


def downgrade() -> None:
    op.drop_index("uq_credit_transactions_legacy_import_user", table_name="credit_transactions")
