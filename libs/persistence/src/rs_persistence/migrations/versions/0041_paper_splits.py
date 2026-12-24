"""paper_split and paper_hold: splits, and the stocks on hold while one is suspected.

A split is part of the record an account is worked out from. Both are user state the
operator's backup carries.

Revision ID: 0041
Revises: 0040
"""

import sqlalchemy as sa
from alembic import op

revision = "0041"
down_revision = "0040"
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.create_table(
        "paper_split",
        sa.Column("id", sa.BigInteger, sa.Identity(always=True), primary_key=True),
        sa.Column("symbol", sa.Text, nullable=False),
        sa.Column("day", sa.Date, nullable=False),
        sa.Column("new_shares", sa.BigInteger, nullable=False),
        sa.Column("old_shares", sa.BigInteger, nullable=False),
        sa.Column("price", sa.Numeric, nullable=False),
        sa.Column("recorded_at", sa.TIMESTAMP(timezone=True), nullable=False),
        sa.UniqueConstraint("symbol", "day", name="uq_paper_split_symbol_day"),
    )
    op.create_table(
        "paper_hold",
        sa.Column("id", sa.BigInteger, sa.Identity(always=True), primary_key=True),
        sa.Column("symbol", sa.Text, nullable=False),
        sa.Column("day", sa.Date, nullable=False),
        sa.Column("held_at", sa.TIMESTAMP(timezone=True), nullable=False),
        sa.Column("price", sa.Numeric, nullable=False),
        sa.Column("price_day", sa.Date, nullable=False),
        sa.Column("quoted", sa.Numeric, nullable=False),
        sa.Column("previous_close", sa.Numeric),
        sa.Column("signs", sa.Text, nullable=False),
        sa.Column("released_at", sa.TIMESTAMP(timezone=True)),
        sa.Column("pinged_at", sa.TIMESTAMP(timezone=True)),
    )
    op.create_index(
        "uq_paper_hold_open", "paper_hold", ["symbol"], unique=True, postgresql_where=sa.text("released_at IS NULL")
    )


def downgrade() -> None:
    # A release without splits cannot read their notices, or a trade refused for a hold.
    op.execute("DELETE FROM paper_notice WHERE kind = 'split'")
    op.execute("DELETE FROM paper_trade_request WHERE refusal = 'on_hold'")
    op.drop_table("paper_hold")
    op.drop_table("paper_split")
