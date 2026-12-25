"""allow a negative credit balance after a refunded purchase

Revision ID: 7a3c9d4e1f85
Revises: 6f2b8c3d0e74
Create Date: 2026-12-25 13:00:00.000000

"""

from alembic import op

revision: str = "7a3c9d4e1f85"
down_revision: str = "6f2b8c3d0e74"
branch_labels = None
depends_on = None

NAME = "ck_credit_balances_balance_non_negative"


def upgrade() -> None:
    op.drop_constraint(NAME, "credit_balances", type_="check")


def downgrade() -> None:
    # NOT VALID: rows that are already negative must not block a rollback.
    op.execute(
        f"ALTER TABLE credit_balances ADD CONSTRAINT {NAME} CHECK (balance >= 0) NOT VALID"
    )
