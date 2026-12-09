"""store user emails in lowercase

Revision ID: 3c8d5e0f2a41
Revises: 2b7c4d9e1f30
Create Date: 2026-12-09 23:10:00.000000

"""
from typing import Sequence, Union

from alembic import op


# revision identifiers, used by Alembic.
revision: str = "3c8d5e0f2a41"
down_revision: str = "2b7c4d9e1f30"
branch_labels: Union[str, Sequence[str], None] = None
depends_on: Union[str, Sequence[str], None] = None


def upgrade() -> None:
    # Fails on the unique index if two accounts differ only by case: resolve
    # those by hand first (none exist at the time of writing).
    op.execute("UPDATE users SET email = lower(email) WHERE email <> lower(email)")
    op.create_check_constraint("ck_users_email_lowercase", "users", "email = lower(email)")


def downgrade() -> None:
    op.drop_constraint("ck_users_email_lowercase", "users", type_="check")
