"""Track records per kind of hit, and the rest of the day.

outcome and track_record gain `kind` ("" for a Trigger with one Track record), part of
track_record's key; track_record gains the rest-of-day values. The downgrade drops the rows
of any kind, which the earlier key cannot hold; the nightly job rewrites both tables.

Revision ID: 0033
Revises: 0032
"""

import sqlalchemy as sa
from alembic import op

revision = "0033"
down_revision = "0032"
branch_labels = None
depends_on = None


def upgrade() -> None:
    for table in ("outcome", "track_record"):
        op.add_column(table, sa.Column("kind", sa.Text, nullable=False, server_default=sa.text("''")))
    op.drop_constraint("track_record_pkey", "track_record", type_="primary")
    op.create_primary_key("track_record_pkey", "track_record", ["trigger", "rule_version", "kind", "horizon"])
    op.add_column(
        "track_record",
        sa.Column("rest_of_day_cases", sa.Integer, nullable=False, server_default=sa.text("0")),
    )
    op.add_column("track_record", sa.Column("rest_of_day_median_excess", sa.Double))
    op.add_column("track_record", sa.Column("rest_of_day_share_beating", sa.Double))


def downgrade() -> None:
    for column in ("rest_of_day_share_beating", "rest_of_day_median_excess", "rest_of_day_cases"):
        op.drop_column("track_record", column)
    for table in ("outcome", "track_record"):
        op.execute(f"DELETE FROM {table} WHERE kind <> ''")
    op.drop_constraint("track_record_pkey", "track_record", type_="primary")
    op.create_primary_key("track_record_pkey", "track_record", ["trigger", "rule_version", "horizon"])
    for table in ("outcome", "track_record"):
        op.drop_column(table, "kind")
