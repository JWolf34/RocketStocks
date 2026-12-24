"""paper_view: who opened their positions or the Leaderboard.

One row per opening, so the operator can see whether friends still play. It is user state
the operator's backup carries.

Revision ID: 0038
Revises: 0037
"""

import sqlalchemy as sa
from alembic import op
from sqlalchemy.dialects.postgresql import ENUM

revision = "0038"
down_revision = "0037"
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.execute("CREATE TYPE paper_view_kind AS ENUM ('positions', 'leaderboard')")
    op.create_table(
        "paper_view",
        sa.Column("id", sa.BigInteger, sa.Identity(always=True), primary_key=True),
        sa.Column("discord_user_id", sa.BigInteger, nullable=False),
        sa.Column("viewed_at", sa.TIMESTAMP(timezone=True), nullable=False),
        sa.Column("view", ENUM(name="paper_view_kind", create_type=False), nullable=False),
    )


def downgrade() -> None:
    op.drop_table("paper_view")
    op.execute("DROP TYPE paper_view_kind")
