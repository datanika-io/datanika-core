"""Add contact_messages for visitor contact-form persistence.

**Expand/contract (SPEC_EXPAND_CONTRACT_MIGRATIONS).** ``CREATE TABLE`` is
allowed in the release that starts writing it. Previously deployed code never
reads this table.

Revision ID: a1c8e4f2b9d0
Revises: f3a8c1d9e2b7
Create Date: 2027-01-02 16:40:00.000000
"""

from collections.abc import Sequence

import sqlalchemy as sa
from alembic import op

revision: str = "a1c8e4f2b9d0"
down_revision: str | None = "f3a8c1d9e2b7"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None


def upgrade() -> None:
    op.create_table(
        "contact_messages",
        sa.Column("id", sa.Integer(), autoincrement=True, nullable=False),
        sa.Column("name", sa.String(length=200), nullable=False),
        sa.Column("email", sa.String(length=200), nullable=False),
        sa.Column("message", sa.Text(), nullable=False),
        sa.Column(
            "created_at",
            sa.DateTime(timezone=True),
            server_default=sa.func.now(),
            nullable=False,
        ),
        sa.Column("telegram_status", sa.String(length=16), nullable=False),
        sa.Column("email_status", sa.String(length=16), nullable=False),
        sa.PrimaryKeyConstraint("id"),
    )
    connection = op.get_bind()
    connection.commit()


def downgrade() -> None:
    op.drop_table("contact_messages")
