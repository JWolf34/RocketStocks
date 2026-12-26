"""track_record.case_sizes and ordinary_sizes: the spread of move sizes behind the two shares.

A share for each bin of move size, for the past cases and for the same stocks' ordinary
days. Rows from before hold nulls until the nightly job rewrites them.

Revision ID: 0045
Revises: 0042
"""

import sqlalchemy as sa
from alembic import op
from sqlalchemy.dialects import postgresql

revision = "0045"
down_revision = "0042"
branch_labels = None
depends_on = None


def upgrade() -> None:
    for column in ("case_sizes", "ordinary_sizes"):
        op.add_column("track_record", sa.Column(column, postgresql.ARRAY(sa.Double), nullable=True))


def downgrade() -> None:
    for column in ("ordinary_sizes", "case_sizes"):
        op.drop_column("track_record", column)
