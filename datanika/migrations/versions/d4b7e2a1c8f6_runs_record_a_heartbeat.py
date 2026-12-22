"""``runs`` records a heartbeat from the worker that claimed the run.

SPEC_INCREMENTAL_UPLOADS §2.4, core#1764. A redelivered message must not
start the engine again. A worker that dies mid-run is then the only thing
that would have picked the row up, so the sweep fails a running row whose
heartbeat is stale. NULL is not stale: the previously deployed worker never
writes this column.

**Expand/contract (SPEC_EXPAND_CONTRACT_MIGRATIONS).** One nullable
``ADD COLUMN``, no default, no backfill.

Revision ID: d4b7e2a1c8f6
Revises: a8c3e1d9f4b2
Create Date: 2026-12-23 00:00:00.000000
"""

from collections.abc import Sequence

import sqlalchemy as sa
from alembic import op

revision: str = "d4b7e2a1c8f6"
down_revision: str | None = "a8c3e1d9f4b2"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None


def upgrade() -> None:
    op.add_column("runs", sa.Column("heartbeat_at", sa.DateTime(timezone=True), nullable=True))


def downgrade() -> None:
    op.drop_column("runs", "heartbeat_at")
