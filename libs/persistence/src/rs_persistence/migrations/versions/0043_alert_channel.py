"""alerts.channel_id: the channel each Alert was sent to.

The bot stores it with the sending mark, as paper_fill does, so the Alert's thread and the
check after a crash look where the Alert went even if the Alert channel has since changed.
Alerts stored before have none, and the bot takes the current channel for them.

Revision ID: 0043
Revises: 0042
"""

import sqlalchemy as sa
from alembic import op

revision = "0043"
down_revision = "0042"
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.add_column("alerts", sa.Column("channel_id", sa.BigInteger))


def downgrade() -> None:
    op.drop_column("alerts", "channel_id")
