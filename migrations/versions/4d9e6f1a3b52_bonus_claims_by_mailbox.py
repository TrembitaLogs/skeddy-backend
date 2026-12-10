"""registration bonus claims also keyed on the mailbox (+tag dropped)

Revision ID: 4d9e6f1a3b52
Revises: 3c8d5e0f2a41
Create Date: 2026-12-10 18:00:00.000000

"""
from typing import Sequence, Union

from alembic import op


# revision identifiers, used by Alembic.
revision: str = "4d9e6f1a3b52"
down_revision: str = "3c8d5e0f2a41"
branch_labels: Union[str, Sequence[str], None] = None
depends_on: Union[str, Sequence[str], None] = None


def upgrade() -> None:
    # The claim key now drops the +tag (app.services.email_service.mailbox_address).
    # Add that key for live accounts that already got the bonus, so a +tag claim
    # made before the change still blocks the bare mailbox. The regex mirrors
    # mailbox_address: cut the local part at its first '+', keep the last '@' on.
    op.execute(
        r"""
        INSERT INTO registration_bonus_claims (email_hash)
        SELECT DISTINCT encode(sha256(convert_to(
            regexp_replace(lower(trim(u.email)), '^([^+]*)\+.*@([^@]*)$', '\1@\2'),
            'UTF8')), 'hex')
        FROM credit_transactions ct
        JOIN users u ON u.id = ct.user_id
        WHERE ct.type = 'REGISTRATION_BONUS'
        ON CONFLICT DO NOTHING
        """
    )


def downgrade() -> None:
    # Extra claims only block bonuses that were already paid; nothing to undo.
    pass
