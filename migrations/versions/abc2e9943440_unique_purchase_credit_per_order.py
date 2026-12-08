"""unique purchase credit per order

Revision ID: abc2e9943440
Revises: b1c2d3e4f5a6
Create Date: 2026-12-08 12:00:00.000000

"""
from typing import Sequence, Union

from alembic import op
import sqlalchemy as sa


# revision identifiers, used by Alembic.
revision: str = "abc2e9943440"
down_revision: str = "b1c2d3e4f5a6"
branch_labels: Union[str, Sequence[str], None] = None
depends_on: Union[str, Sequence[str], None] = None


def upgrade() -> None:
    op.create_index(
        "uq_credit_transactions_purchase_reference",
        "credit_transactions",
        ["reference_id"],
        unique=True,
        postgresql_where=sa.text("type = 'PURCHASE'"),
    )


def downgrade() -> None:
    op.drop_index("uq_credit_transactions_purchase_reference", table_name="credit_transactions")
