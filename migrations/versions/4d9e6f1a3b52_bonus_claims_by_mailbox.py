"""registration bonus claims also keyed on the mailbox (+tag and Gmail dots dropped)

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
    # The claim key is now the mailbox (app.services.email_service.mailbox_address):
    # +tag dropped, and for gmail.com / googlemail.com dots dropped and the domain
    # set to gmail.com. Add that key for live accounts that already got the bonus,
    # so a claim made before the change still blocks the other addresses of that
    # mailbox. Addresses split at their last '@', as rpartition does.
    # Limits: the key comes from the current email, so an address changed after
    # the bonus is not re-keyed; and Postgres lower()/trim() match Python only
    # for ASCII, so a non-ASCII address may get a key the app never computes.
    op.execute(
        r"""
        INSERT INTO registration_bonus_claims (email_hash)
        SELECT DISTINCT encode(sha256(convert_to(
            CASE
                WHEN dom IS NULL THEN e
                WHEN dom IN ('gmail.com', 'googlemail.com')
                    THEN replace(loc, '.', '') || '@gmail.com'
                ELSE loc || '@' || dom
            END, 'UTF8')), 'hex')
        FROM (
            SELECT e,
                   substring(e FROM '@([^@]*)$') AS dom,
                   split_part(substring(e FROM '^(.*)@[^@]*$'), '+', 1) AS loc
            FROM (
                SELECT lower(trim(u.email)) AS e
                FROM credit_transactions ct
                JOIN users u ON u.id = ct.user_id
                WHERE ct.type = 'REGISTRATION_BONUS'
            ) AS holders
        ) AS parts
        ON CONFLICT DO NOTHING
        """
    )


def downgrade() -> None:
    # Extra claims only block bonuses that were already paid; nothing to undo.
    pass
