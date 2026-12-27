"""paper_close: positions closed because their stock left the listings.

With the fills it is the record an account is worked out from. It is user state the
operator's backup carries.

Revision ID: 0040
Revises: 0039
"""

import sqlalchemy as sa
from alembic import op

revision = "0040"
down_revision = "0039"
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.create_table(
        "paper_close",
        sa.Column("id", sa.BigInteger, sa.Identity(always=True), primary_key=True),
        sa.Column("player_id", sa.BigInteger, nullable=False),
        sa.Column("symbol", sa.Text, nullable=False),
        sa.Column("shares", sa.BigInteger, nullable=False),
        sa.Column("price", sa.Numeric, nullable=False),
        sa.Column("price_day", sa.Date, nullable=False),
        sa.Column("price_at", sa.TIMESTAMP(timezone=True)),
        sa.Column("closed_at", sa.TIMESTAMP(timezone=True), nullable=False),
    )
    op.create_index("ix_paper_close_player_id", "paper_close", ["player_id", "id"])


def downgrade() -> None:
    # A release without closed positions cannot read their notices.
    op.execute("DELETE FROM paper_notice WHERE kind IN ('position_closed', 'waiting_not_listed')")
    op.drop_table("paper_close")
