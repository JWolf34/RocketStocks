"""report_delivery: the Report owed to each posted Alert's thread.

One row per Alert, written by the bot in the transaction that records the Alert as posted,
with the states, sending mark and attempt count of `alerts`. Alerts posted before this
revision get no row, so they get no Report. The downgrade drops the table.

Revision ID: 0028
Revises: 0027
"""

import sqlalchemy as sa
from alembic import op
from sqlalchemy.dialects.postgresql import ENUM

revision = "0028"
down_revision = "0027"
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.create_table(
        "report_delivery",
        sa.Column("alert_id", sa.BigInteger, sa.ForeignKey("alerts.id"), primary_key=True, autoincrement=False),
        sa.Column(
            "delivery",
            ENUM(name="alert_delivery", create_type=False),
            nullable=False,
            server_default="pending",
        ),
        sa.Column("sending_at", sa.TIMESTAMP(timezone=True)),
        sa.Column("posted_at", sa.TIMESTAMP(timezone=True)),
        sa.Column("message_id", sa.BigInteger),
        sa.Column("post_attempts", sa.Integer, nullable=False, server_default="0"),
    )
    op.create_index(
        "ix_report_delivery_undelivered",
        "report_delivery",
        ["alert_id"],
        postgresql_where=sa.text("delivery IN ('pending', 'sending')"),
    )


def downgrade() -> None:
    op.drop_table("report_delivery")
