"""candidate_verdict gains `withheld`: a hit of a Trigger that is not set to post.

The downgrade drops the withheld candidates, which the earlier type cannot hold, and rebuilds
the type without the value; the index whose predicate names the type is rebuilt around that.

Revision ID: 0032
Revises: 0031
"""

import sqlalchemy as sa
from alembic import op

revision = "0032"
down_revision = "0031"
branch_labels = None
depends_on = None

EARLIER_VERDICTS = ("posted", "reply", "below_bar", "over_budget", "repeat", "stale")


def upgrade() -> None:
    op.execute("ALTER TYPE candidate_verdict ADD VALUE 'withheld'")


def downgrade() -> None:
    op.drop_index("ix_candidate_announced_day", table_name="candidate")
    op.execute("DELETE FROM candidate WHERE verdict = 'withheld'")
    op.execute("ALTER TYPE candidate_verdict RENAME TO candidate_verdict_with_withheld")
    verdicts = ", ".join(f"'{v}'" for v in EARLIER_VERDICTS)
    op.execute(f"CREATE TYPE candidate_verdict AS ENUM ({verdicts})")
    op.execute(
        "ALTER TABLE candidate ALTER COLUMN verdict TYPE candidate_verdict"
        " USING verdict::text::candidate_verdict"
    )
    op.execute("DROP TYPE candidate_verdict_with_withheld")
    op.create_index(
        "ix_candidate_announced_day",
        "candidate",
        ["day"],
        postgresql_where=sa.text("verdict IN ('posted', 'reply')"),
    )
