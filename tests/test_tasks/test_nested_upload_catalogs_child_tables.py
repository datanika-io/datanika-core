"""Nested file uploads catalogue dlt child tables (core#1796).

A JSON load writes the parent table and child tables such as
``orders__items``. Catalog sync must keep those children.
"""

from __future__ import annotations

import json

import duckdb
from cryptography.fernet import Fernet
from sqlalchemy import select

from datanika.config import settings
from datanika.models.catalog_entry import CatalogEntry, CatalogEntryType
from datanika.models.connection import Connection, ConnectionDirection, ConnectionType
from datanika.models.dependency import NodeType
from datanika.models.upload import Upload, UploadStatus
from datanika.models.user import Organization
from datanika.services.encryption import EncryptionService
from datanika.services.execution_service import ExecutionService
from datanika.services.file_upload_service import FileUploadService
from datanika.tasks.upload_tasks import run_upload

_NESTED_ORDERS = json.dumps([{"order_id": 1001, "items": [{"sku": "mug", "qty": 2}]}]).encode()


def test_nested_json_upload_catalogues_child_tables(db_session, tmp_path, monkeypatch):
    monkeypatch.setattr(settings, "file_uploads_dir", str(tmp_path / "uploads"))
    monkeypatch.setattr(settings, "dlt_pipelines_dir", str(tmp_path / "dlt"))
    monkeypatch.setattr(settings, "dbt_projects_dir", str(tmp_path / "dbt"))

    encryption = EncryptionService(Fernet.generate_key().decode())
    org = Organization(name="Acme", slug=f"acme-1796-nested-{tmp_path.name[-12:]}")
    db_session.add(org)
    db_session.flush()

    files = FileUploadService(settings.file_uploads_dir)
    uploaded = files.save_file(db_session, org.id, "orders.json", _NESTED_ORDERS)
    source = Connection(
        org_id=org.id,
        name="uploaded json",
        connection_type=ConnectionType.JSON,
        direction=ConnectionDirection.SOURCE,
        config_encrypted=encryption.encrypt({"uploaded_file_id": uploaded.id}),
    )
    destination_path = tmp_path / "warehouse.duckdb"
    destination = Connection(
        org_id=org.id,
        name="warehouse",
        connection_type=ConnectionType.DUCKDB,
        direction=ConnectionDirection.DESTINATION,
        config_encrypted=encryption.encrypt({"path": str(destination_path)}),
    )
    db_session.add_all([source, destination])
    db_session.flush()

    upload = Upload(
        org_id=org.id,
        name="Nested Orders",
        source_connection_id=source.id,
        destination_connection_id=destination.id,
        dlt_config={"uploaded_file_id": uploaded.id},
        status=UploadStatus.DRAFT,
    )
    db_session.add(upload)
    db_session.flush()

    run = ExecutionService().create_run(db_session, org.id, NodeType.UPLOAD, upload.id)
    run_upload(run.id, org.id, session=db_session, encryption=encryption)
    db_session.refresh(run)
    assert run.status.value == "success", run.error_message

    with duckdb.connect(str(destination_path), read_only=True) as connection:
        loaded = {
            row[0]
            for row in connection.execute(
                "SELECT table_name FROM information_schema.tables "
                "WHERE table_schema = 'nested_orders' AND table_type = 'BASE TABLE'"
            ).fetchall()
            if not str(row[0]).startswith("_dlt")
        }
    assert "orders" in loaded, loaded
    child_tables = {name for name in loaded if name.startswith("orders__")}
    assert child_tables, loaded

    catalogued = {
        entry.table_name
        for entry in db_session.scalars(
            select(CatalogEntry).where(
                CatalogEntry.org_id == org.id,
                CatalogEntry.origin_id == upload.id,
                CatalogEntry.entry_type == CatalogEntryType.SOURCE_TABLE,
                CatalogEntry.deleted_at.is_(None),
            )
        )
    }
    assert "orders" in catalogued, catalogued
    missing = child_tables - catalogued
    assert not missing, f"child tables loaded but not catalogued: {missing}"
