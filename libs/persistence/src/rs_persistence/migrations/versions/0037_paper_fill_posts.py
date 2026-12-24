"""channel_setting and the delivery cursor of paper_fill: fills posted in a channel.

channel_setting is the channel an admin chose for one kind of post. paper_fill gains the
states, sending mark and attempt count of `alerts`, with the channel and the line of the last
send, so a crash mid-send can be checked against that channel's history. Fills already stored
start as pending; without a channel set before them they are never posted.

Revision ID: 0037
Revises: 0036
"""

import sqlalchemy as sa
from alembic import op
from sqlalchemy.dialects.postgresql import ENUM

revision = "0037"
down_revision = "0036"
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.create_table(
        "channel_setting",
        sa.Column("purpose", sa.Text, primary_key=True),
        sa.Column("channel_id", sa.BigInteger, nullable=False),
        sa.Column("set_at", sa.TIMESTAMP(timezone=True), nullable=False),
    )
    op.add_column(
        "paper_fill",
        sa.Column(
            "delivery",
            ENUM(name="alert_delivery", create_type=False),
            nullable=False,
            server_default="pending",
        ),
    )
    op.add_column("paper_fill", sa.Column("sending_at", sa.TIMESTAMP(timezone=True)))
    op.add_column("paper_fill", sa.Column("posted_at", sa.TIMESTAMP(timezone=True)))
    op.add_column("paper_fill", sa.Column("message_id", sa.BigInteger))
    op.add_column("paper_fill", sa.Column("post_attempts", sa.Integer, nullable=False, server_default="0"))
    op.add_column("paper_fill", sa.Column("channel_id", sa.BigInteger))
    op.add_column("paper_fill", sa.Column("post_text", sa.Text))
    op.create_index(
        "ix_paper_fill_undelivered",
        "paper_fill",
        ["id"],
        postgresql_where=sa.text("delivery IN ('pending', 'sending')"),
    )


def downgrade() -> None:
    op.drop_index("ix_paper_fill_undelivered", "paper_fill")
    for column in ("post_text", "channel_id", "post_attempts", "message_id", "posted_at", "sending_at", "delivery"):
        op.drop_column("paper_fill", column)
    op.drop_table("channel_setting")
