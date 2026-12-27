"""Drop option_contract.open_interest: the evening chains' open interest is mostly a false 0.

From about 18:10 ET Schwab answers 0 for most contracts that have open interest, so open
interest is stored only by the morning pass, in option_open_interest. The column is dropped
from compressed chunks too. The downgrade brings the column back empty and therefore
nullable, rather than filling it with zeros that would read as observations.

Revision ID: 0032
Revises: 0031
"""

import sqlalchemy as sa
from alembic import op

revision = "0032"
down_revision = "0031"
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.drop_column("option_contract", "open_interest")


def downgrade() -> None:
    op.add_column("option_contract", sa.Column("open_interest", sa.BigInteger))
