"""``users.hear_about`` records optional signup attribution.

**Expand/contract (SPEC_EXPAND_CONTRACT_MIGRATIONS).** One nullable
``ADD COLUMN``, no default, no backfill. Previously deployed code never
reads the column.

Revision ID: f3a8c1d9e2b7
Revises: c9d1e4f7a2b8
Create Date: 2026-12-30 12:20:00.000000
"""

from collections.abc import Sequence

import sqlalchemy as sa
from alembic import op

revision: str = "f3a8c1d9e2b7"
down_revision: str | None = "c9d1e4f7a2b8"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None


def upgrade() -> None:
    op.add_column(
        "users",
        sa.Column("hear_about", sa.String(length=32), nullable=True),
    )


def downgrade() -> None:
    op.drop_column("users", "hear_about")
