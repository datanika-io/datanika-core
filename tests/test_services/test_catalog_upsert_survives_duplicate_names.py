"""Catalog upsert must survive destination-scoped duplicate names (core#1796).

On 23d43ae, ``upsert_entry`` matches ``connection_id`` when it is set, so two
live rows can share table, schema, and dataset names. Pipeline and
transformation sync still call it without ``connection_id``. The match also
skips a null-connection row and ignores ``entry_type``.
"""

from __future__ import annotations

from sqlalchemy import select

from datanika.models.catalog_entry import CatalogEntry, CatalogEntryType
from datanika.models.connection import Connection, ConnectionDirection, ConnectionType
from datanika.models.dependency import NodeType
from datanika.models.user import Organization
from datanika.services.catalog_service import CatalogService


def _destination(session, org_id: int, name: str) -> Connection:
    connection = Connection(
        org_id=org_id,
        name=name,
        connection_type=ConnectionType.DUCKDB,
        direction=ConnectionDirection.DESTINATION,
        config_encrypted="unused",
    )
    session.add(connection)
    session.flush()
    return connection


def test_unscoped_upsert_does_not_raise_when_two_destinations_share_names(db_session):
    org = Organization(name="Acme", slug="acme-catalog-upsert-dup")
    db_session.add(org)
    db_session.flush()
    first = _destination(db_session, org.id, "warehouse-a")
    second = _destination(db_session, org.id, "warehouse-b")
    svc = CatalogService()

    left = svc.upsert_entry(
        db_session,
        org.id,
        CatalogEntryType.SOURCE_TABLE,
        NodeType.UPLOAD,
        1,
        "orders",
        "analytics",
        "analytics",
        connection_id=first.id,
    )
    right = svc.upsert_entry(
        db_session,
        org.id,
        CatalogEntryType.SOURCE_TABLE,
        NodeType.UPLOAD,
        2,
        "orders",
        "analytics",
        "analytics",
        connection_id=second.id,
    )
    assert left.id != right.id
    assert left.connection_id == first.id
    assert right.connection_id == second.id

    model = svc.upsert_entry(
        db_session,
        org.id,
        CatalogEntryType.DBT_MODEL,
        NodeType.TRANSFORMATION,
        9,
        "orders",
        "analytics",
        "analytics",
    )
    assert model.entry_type == CatalogEntryType.DBT_MODEL
    assert model.origin_id == 9

    live = db_session.scalars(
        select(CatalogEntry).where(
            CatalogEntry.org_id == org.id,
            CatalogEntry.table_name == "orders",
            CatalogEntry.deleted_at.is_(None),
        )
    ).all()
    source_ids = {
        row.connection_id for row in live if row.entry_type == CatalogEntryType.SOURCE_TABLE
    }
    assert source_ids == {first.id, second.id}


def test_scoped_upsert_updates_a_null_connection_row_instead_of_duplicating(db_session):
    org = Organization(name="Acme", slug="acme-catalog-upsert-null")
    db_session.add(org)
    db_session.flush()
    destination = _destination(db_session, org.id, "warehouse")
    svc = CatalogService()

    legacy = svc.upsert_entry(
        db_session,
        org.id,
        CatalogEntryType.SOURCE_TABLE,
        NodeType.UPLOAD,
        1,
        "orders",
        "analytics",
        "analytics",
    )
    assert legacy.connection_id is None

    scoped = svc.upsert_entry(
        db_session,
        org.id,
        CatalogEntryType.SOURCE_TABLE,
        NodeType.UPLOAD,
        1,
        "orders",
        "analytics",
        "analytics",
        connection_id=destination.id,
    )
    assert scoped.id == legacy.id
    assert scoped.connection_id == destination.id

    live = db_session.scalars(
        select(CatalogEntry).where(
            CatalogEntry.org_id == org.id,
            CatalogEntry.table_name == "orders",
            CatalogEntry.deleted_at.is_(None),
        )
    ).all()
    assert len(live) == 1
