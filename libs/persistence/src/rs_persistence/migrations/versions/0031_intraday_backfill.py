"""intraday_backfill, schwab_budget and the suspected-split label of a reading.

intraday_backfill is one row per stock the backfill has answered for, so a rerun resumes and a
stock with no history is not asked every time. schwab_budget is the one row through which the
daemon and the backfill, separate processes, space their calls to Schwab. A backfilled reading
whose price or volume may be on another split basis than the daily bars carries suspected_split.

Revision ID: 0031
Revises: 0030
"""

import sqlalchemy as sa
from alembic import op
from sqlalchemy.dialects.postgresql import ENUM

revision = "0031"
down_revision = "0030"
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.add_column(
        "intraday_reading",
        sa.Column("suspected_split", sa.Boolean, nullable=False, server_default=sa.false()),
    )

    op.execute("CREATE TYPE backfill_status AS ENUM ('filled', 'empty')")
    op.create_table(
        "intraday_backfill",
        sa.Column("symbol", sa.Text, nullable=False),
        sa.Column("status", ENUM(name="backfill_status", create_type=False), nullable=False),
        sa.Column("through", sa.Date, nullable=False),
        sa.Column("requested_as", sa.Text, nullable=False),
        sa.Column("attempted_at", sa.TIMESTAMP(timezone=True), nullable=False),
        sa.PrimaryKeyConstraint("symbol"),
    )

    op.create_table(
        "schwab_budget",
        sa.Column("id", sa.SmallInteger, nullable=False, autoincrement=False),
        sa.Column("next_free_at", sa.TIMESTAMP(timezone=True), nullable=False),
        sa.Column("priority_at", sa.TIMESTAMP(timezone=True), nullable=False),
        sa.PrimaryKeyConstraint("id"),
    )


def downgrade() -> None:
    op.drop_table("schwab_budget")
    op.drop_table("intraday_backfill")
    op.execute("DROP TYPE backfill_status")
    op.drop_column("intraday_reading", "suspected_split")
