"""``runs`` records the dependency-wait clocks.

SPEC_DBT_PROJECT_AND_DOWNSTREAM, core#1765. The wait is two absolute clocks
plus the last decision, so a restart or a redelivery does not start them
over, and ``/runs`` can read them without running the check. NULL is "this
run is not waiting": previously deployed code never writes these columns.

**Expand/contract (SPEC_EXPAND_CONTRACT_MIGRATIONS).** Four nullable
``ADD COLUMN``, no default, no backfill.

Revision ID: e5c8f1a2b6d4
Revises: d4b7e2a1c8f6
Create Date: 2026-12-23 12:00:00.000000
"""

from collections.abc import Sequence

import sqlalchemy as sa
from alembic import op

revision: str = "e5c8f1a2b6d4"
down_revision: str | None = "d4b7e2a1c8f6"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None


def upgrade() -> None:
    op.add_column(
        "runs", sa.Column("dep_unsatisfied_at", sa.DateTime(timezone=True), nullable=True)
    )
    op.add_column(
        "runs", sa.Column("dep_in_progress_at", sa.DateTime(timezone=True), nullable=True)
    )
    op.add_column("runs", sa.Column("dep_waiting_for", sa.Text(), nullable=True))
    op.add_column("runs", sa.Column("dep_waiting_until", sa.DateTime(timezone=True), nullable=True))


def downgrade() -> None:
    op.drop_column("runs", "dep_waiting_until")
    op.drop_column("runs", "dep_waiting_for")
    op.drop_column("runs", "dep_in_progress_at")
    op.drop_column("runs", "dep_unsatisfied_at")
