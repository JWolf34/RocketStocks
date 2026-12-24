"""The scale factor of a backfilled reading's volume.

Five-minute bars hold less volume than the daily bar of the same day. `volume` stays what the
source said; `volume_scale` is the day's daily bar volume over its five-minute total, empty on
a live reading and where it could not be measured. A backfilled reading stored before this
has none, and is judged by nothing until it is filled again.

Revision ID: 0035
Revises: 0034
"""

import sqlalchemy as sa
from alembic import op

revision = "0035"
down_revision = "0034"
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.add_column("intraday_reading", sa.Column("volume_scale", sa.Double))


def downgrade() -> None:
    op.drop_column("intraday_reading", "volume_scale")
