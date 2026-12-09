"""store user emails in lowercase

Revision ID: 3c8d5e0f2a41
Revises: 2b7c4d9e1f30
Create Date: 2026-12-09 23:10:00.000000

"""
from typing import Sequence, Union

from alembic import op
import sqlalchemy as sa


# revision identifiers, used by Alembic.
revision: str = "3c8d5e0f2a41"
down_revision: str = "2b7c4d9e1f30"
branch_labels: Union[str, Sequence[str], None] = None
depends_on: Union[str, Sequence[str], None] = None


def upgrade() -> None:
    # Accounts that differ only by case would collide on the unique index:
    # stop with the list so they can be merged or renamed by hand first.
    duplicates = op.get_bind().execute(
        sa.text(
            "SELECT lower(email), array_agg(id::text ORDER BY created_at) FROM users "
            "GROUP BY lower(email) HAVING count(*) > 1"
        )
    ).fetchall()
    if duplicates:
        listed = "; ".join(f"{email}: {', '.join(ids)}" for email, ids in duplicates)
        raise RuntimeError(f"Emails differing only by case, resolve before migrating: {listed}")
    op.execute("UPDATE users SET email = lower(email) WHERE email <> lower(email)")
    op.create_check_constraint("ck_users_email_lowercase", "users", "email = lower(email)")


def downgrade() -> None:
    op.drop_constraint("ck_users_email_lowercase", "users", type_="check")
