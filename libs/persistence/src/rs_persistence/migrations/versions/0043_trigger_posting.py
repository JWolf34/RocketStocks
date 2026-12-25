"""trigger_posting: what each Trigger posts.

One row per Trigger an admin has chosen for with `/setup posting`; a Trigger without one has
its default.

Revision ID: 0043
Revises: 0042
"""

import sqlalchemy as sa
from alembic import op

revision = "0043"
down_revision = "0042"
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.create_table(
        "trigger_posting",
        sa.Column("trigger", sa.Text, primary_key=True),
        sa.Column("choice", sa.Text, nullable=False),
        sa.CheckConstraint("choice IN ('off', 'on', 'price_moves')", name="trigger_posting_choice_check"),
    )


def downgrade() -> None:
    op.drop_table("trigger_posting")
