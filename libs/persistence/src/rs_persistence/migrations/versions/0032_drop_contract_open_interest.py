"""Drop option_contract.open_interest: the evening chain's open interest is not usable.

Schwab sends 0 for most contracts from about 18:10 ET, and a stored 0 cannot be told from a
real one. Where it was compared (session 2026-12-22), every value that was not 0 equalled what
the morning pass had settled for the session before, which option_open_interest keeps.

Timescale drops the column from compressed chunks as they are, without decompressing them; the
space comes back only as chunks are rewritten.

A downgrade cannot bring the values back. The earlier code needs the column filled, so every
row then reads 0; option_open_interest still holds the settled values.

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
    # Compressed chunks take a new NOT NULL column only with a default, which 0025 did not have.
    op.add_column(
        "option_contract", sa.Column("open_interest", sa.BigInteger, nullable=False, server_default=sa.text("0"))
    )
    op.alter_column("option_contract", "open_interest", server_default=None)
