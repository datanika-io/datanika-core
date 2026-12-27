"""``users.sessions_ended_at`` records when other sessions were ended.

**Expand/contract (SPEC_EXPAND_CONTRACT_MIGRATIONS).** One nullable
``ADD COLUMN``, no default, no backfill. Previously deployed code never
reads the column.

Revision ID: c9d1e4f7a2b8
Revises: e5c8f1a2b6d4
Create Date: 2026-12-27 18:00:00.000000
"""

from collections.abc import Sequence

import sqlalchemy as sa
from alembic import op

revision: str = "c9d1e4f7a2b8"
down_revision: str | None = "e5c8f1a2b6d4"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None


def upgrade() -> None:
    op.add_column(
        "users",
        sa.Column("sessions_ended_at", sa.DateTime(timezone=True), nullable=True),
    )


def downgrade() -> None:
    op.drop_column("users", "sessions_ended_at")
