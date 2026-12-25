"""seed clustering_max_diameter_miles

Revision ID: 6f2b8c3d0e74
Revises: 5e1a7b2c9d63
Create Date: 2026-12-25 12:00:00.000000

"""

import sqlalchemy as sa
from alembic import op

revision: str = "6f2b8c3d0e74"
down_revision: str = "5e1a7b2c9d63"
branch_labels = None
depends_on = None

KEY = "clustering_max_diameter_miles"
VALUE = "32"


def upgrade() -> None:
    """Add the setting so that it shows in the admin App Config table (idempotent)."""
    op.execute(
        sa.text(
            "INSERT INTO app_configs (key, value) VALUES (:key, :value) "
            "ON CONFLICT (key) DO NOTHING"
        ).bindparams(key=KEY, value=VALUE)
    )


def downgrade() -> None:
    op.execute(sa.text("DELETE FROM app_configs WHERE key = :key").bindparams(key=KEY))
