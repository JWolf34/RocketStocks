"""paper_trade_request and paper_fill: paper trading.

paper_trade_request is how the bot asks ingest for a trade, and how ingest answers it.
paper_fill is the record an account is worked out from, one row per filled request, so no
request can fill twice. Both are user state the operator's backup carries.

Revision ID: 0032
Revises: 0031
"""

import sqlalchemy as sa
from alembic import op
from sqlalchemy.dialects.postgresql import ENUM, JSONB

revision = "0032"
down_revision = "0031"
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.execute("CREATE TYPE paper_trade_side AS ENUM ('buy', 'sell')")
    op.execute("CREATE TYPE paper_trade_state AS ENUM ('requested', 'filled', 'refused', 'cancelled')")
    op.create_table(
        "paper_trade_request",
        sa.Column("id", sa.BigInteger, sa.Identity(always=True), primary_key=True),
        sa.Column("player_id", sa.BigInteger, nullable=False),
        sa.Column("requested_at", sa.TIMESTAMP(timezone=True), nullable=False),
        sa.Column("symbol", sa.Text, nullable=False),
        sa.Column("side", ENUM(name="paper_trade_side", create_type=False), nullable=False),
        sa.Column("shares", sa.BigInteger),
        sa.Column(
            "state",
            ENUM(name="paper_trade_state", create_type=False),
            nullable=False,
            server_default=sa.text("'requested'"),
        ),
        sa.Column("refusal", sa.Text),
        sa.Column("facts", JSONB),
        sa.Column("settled_at", sa.TIMESTAMP(timezone=True)),
        sa.CheckConstraint("shares > 0", name="ck_paper_trade_request_shares"),
        # No share count means everything held, which only a sell can ask for.
        sa.CheckConstraint("shares IS NOT NULL OR side = 'sell'", name="ck_paper_trade_request_all"),
    )
    op.create_index(
        "ix_paper_trade_request_open",
        "paper_trade_request",
        ["id"],
        postgresql_where=sa.text("state = 'requested'"),
    )
    op.create_table(
        "paper_fill",
        sa.Column("id", sa.BigInteger, sa.Identity(always=True), primary_key=True),
        sa.Column("request_id", sa.BigInteger, sa.ForeignKey("paper_trade_request.id"), nullable=False),
        sa.Column("player_id", sa.BigInteger, nullable=False),
        sa.Column("symbol", sa.Text, nullable=False),
        sa.Column("side", ENUM(name="paper_trade_side", create_type=False), nullable=False),
        sa.Column("shares", sa.BigInteger, nullable=False),
        sa.Column("price", sa.Numeric, nullable=False),
        sa.Column("traded_at", sa.TIMESTAMP(timezone=True), nullable=False),
        sa.Column("filled_at", sa.TIMESTAMP(timezone=True), nullable=False),
        sa.Column("spy_price", sa.Numeric),
        sa.UniqueConstraint("request_id", name="uq_paper_fill_request_id"),
        sa.CheckConstraint("shares > 0 AND price > 0", name="ck_paper_fill_amounts"),
    )
    op.create_index("ix_paper_fill_player_id", "paper_fill", ["player_id", "id"])


def downgrade() -> None:
    op.drop_table("paper_fill")
    op.drop_table("paper_trade_request")
    op.execute("DROP TYPE paper_trade_state")
    op.execute("DROP TYPE paper_trade_side")
