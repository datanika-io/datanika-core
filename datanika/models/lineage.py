"""Stored model-level lineage for one organization.

Rows are replaced only when a manifest with a ``parent_map`` is persisted.
A missing map leaves the previous rows in place.
"""

from sqlalchemy import BigInteger, String
from sqlalchemy.orm import Mapped, mapped_column

from datanika.models.base import Base, TenantMixin, TimestampMixin


class LineageNode(Base, TenantMixin, TimestampMixin):
    __tablename__ = "lineage_nodes"

    id: Mapped[int] = mapped_column(primary_key=True, autoincrement=True)
    node_key: Mapped[str] = mapped_column(String(512), nullable=False)
    kind: Mapped[str] = mapped_column(String(16), nullable=False)
    name: Mapped[str] = mapped_column(String(255), nullable=False)
    relation: Mapped[str | None] = mapped_column(String(512), nullable=True)
    schema_name: Mapped[str | None] = mapped_column(String(255), nullable=True)
    materialization: Mapped[str | None] = mapped_column(String(32), nullable=True)
    upload_id: Mapped[int | None] = mapped_column(BigInteger, nullable=True)
    connection_id: Mapped[int | None] = mapped_column(BigInteger, nullable=True)


class LineageEdge(Base, TenantMixin, TimestampMixin):
    __tablename__ = "lineage_edges"

    id: Mapped[int] = mapped_column(primary_key=True, autoincrement=True)
    from_key: Mapped[str] = mapped_column(String(512), nullable=False)
    to_key: Mapped[str] = mapped_column(String(512), nullable=False)
