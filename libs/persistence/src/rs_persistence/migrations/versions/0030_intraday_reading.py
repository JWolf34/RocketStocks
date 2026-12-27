"""intraday_reading and intraday_poll: the 15-minute readings of the whole Universe.

intraday_reading is one row per stock per 15-minute mark of a session, a hypertable on
polled_at (the mark) with no retention policy. Hypertable DDL is raw; Alembic cannot infer
it. intraday_poll is one row per poll, so a stock without a reading can be told from a mark
nobody polled.

Sizing: about 13,000 stocks at 26 marks a session is about 340,000 rows a day and 85 million
a year. Chunks of 28 days and segmenting by symbol put about 500 rows of one stock in a
segment, where 7-day chunks would leave about 130.

Revision ID: 0030
Revises: 0029
"""

import sqlalchemy as sa
from alembic import op
from sqlalchemy.dialects.postgresql import ENUM

revision = "0030"
down_revision = "0029"
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.execute("CREATE TYPE reading_origin AS ENUM ('live', 'backfilled')")

    op.create_table(
        "intraday_reading",
        sa.Column("polled_at", sa.TIMESTAMP(timezone=True), nullable=False),
        sa.Column("symbol", sa.Text, nullable=False),
        sa.Column("price", sa.Double, nullable=False),
        sa.Column("previous_close", sa.Double),
        sa.Column("volume", sa.BigInteger, nullable=False),
        sa.Column("quote_time", sa.TIMESTAMP(timezone=True), nullable=False),
        sa.Column("origin", ENUM(name="reading_origin", create_type=False), nullable=False),
        sa.PrimaryKeyConstraint("polled_at", "symbol"),
    )
    op.execute(
        "SELECT create_hypertable('intraday_reading', 'polled_at',"
        " chunk_time_interval => INTERVAL '28 days')"
    )
    op.create_index("ix_intraday_reading_symbol_polled_at", "intraday_reading", ["symbol", "polled_at"])
    op.execute(
        "ALTER TABLE intraday_reading SET (timescaledb.compress,"
        " timescaledb.compress_segmentby = 'symbol',"
        " timescaledb.compress_orderby = 'polled_at DESC')"
    )
    op.execute("SELECT add_compression_policy('intraday_reading', INTERVAL '3 days')")

    op.create_table(
        "intraday_poll",
        sa.Column("polled_at", sa.TIMESTAMP(timezone=True), nullable=False),
        sa.Column("asked", sa.Integer, nullable=False),
        sa.Column("read", sa.Integer, nullable=False),
        sa.Column("failed", sa.Integer, nullable=False),
        sa.Column("completed_at", sa.TIMESTAMP(timezone=True), nullable=False),
        sa.PrimaryKeyConstraint("polled_at"),
    )


def downgrade() -> None:
    op.drop_table("intraday_poll")
    op.drop_table("intraday_reading")
    op.execute("DROP TYPE reading_origin")
