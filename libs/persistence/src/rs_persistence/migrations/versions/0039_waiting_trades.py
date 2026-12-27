"""Waiting trades, and paper_notice: what happened to an account without the player asking.

A trade placed while the market is closed waits, holding cash or shares, for the next open.
paper_notice holds what a player is told afterwards, with the delivery cursor of the direct
message. It is user state the operator's backup carries.

Revision ID: 0039
Revises: 0038
"""

import sqlalchemy as sa
from alembic import op
from sqlalchemy.dialects.postgresql import ENUM, JSONB

revision = "0039"
down_revision = "0038"
branch_labels = None
depends_on = None


def upgrade() -> None:
    # IF NOT EXISTS: the downgrade cannot remove the value.
    op.execute("ALTER TYPE paper_trade_state ADD VALUE IF NOT EXISTS 'waiting'")
    op.add_column("paper_trade_request", sa.Column("opens_at", sa.TIMESTAMP(timezone=True)))
    op.add_column("paper_trade_request", sa.Column("set_aside", sa.Numeric))
    op.create_table(
        "paper_notice",
        sa.Column("id", sa.BigInteger, sa.Identity(always=True), primary_key=True),
        sa.Column("player_id", sa.BigInteger, nullable=False),
        sa.Column("kind", sa.Text, nullable=False),
        sa.Column("symbol", sa.Text, nullable=False),
        sa.Column("happened_at", sa.TIMESTAMP(timezone=True), nullable=False),
        sa.Column("facts", JSONB, nullable=False),
        sa.Column(
            "delivery",
            ENUM(name="alert_delivery", create_type=False),
            nullable=False,
            server_default=sa.text("'pending'"),
        ),
        sa.Column("sending_at", sa.TIMESTAMP(timezone=True)),
        sa.Column("posted_at", sa.TIMESTAMP(timezone=True)),
        sa.Column("message_id", sa.BigInteger),
        sa.Column("post_attempts", sa.Integer, nullable=False, server_default="0"),
        sa.Column("post_text", sa.Text),
    )
    op.create_index("ix_paper_notice_player_id", "paper_notice", ["player_id", "happened_at"])
    op.create_index(
        "ix_paper_notice_undelivered",
        "paper_notice",
        ["id"],
        postgresql_where=sa.text("delivery IN ('pending', 'sending')"),
    )


def downgrade() -> None:
    op.drop_table("paper_notice")
    # A release without waiting trades cannot read one.
    op.execute("UPDATE paper_trade_request SET state = 'cancelled', settled_at = now() WHERE state::text = 'waiting'")
    op.drop_column("paper_trade_request", "set_aside")
    op.drop_column("paper_trade_request", "opens_at")
