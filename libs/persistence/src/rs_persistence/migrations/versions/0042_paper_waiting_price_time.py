"""paper_trade_request.price_day and price_at: when the price a waiting buy was judged at was true.

The player is told that price as the trade begins to wait, so its As-of time is kept with the
request. Rows from before hold nulls.

Revision ID: 0042
Revises: 0041
"""

import sqlalchemy as sa
from alembic import op

revision = "0042"
down_revision = "0041"
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.add_column("paper_trade_request", sa.Column("price_day", sa.Date, nullable=True))
    op.add_column("paper_trade_request", sa.Column("price_at", sa.TIMESTAMP(timezone=True), nullable=True))


def downgrade() -> None:
    op.drop_column("paper_trade_request", "price_at")
    op.drop_column("paper_trade_request", "price_day")
