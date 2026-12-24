"""Catalog sync must not steal a shared child table (core#1796).

A nested load catalogues ``<parent>__<path>``. In a shared dataset another
upload can already own a table with that prefix. Sync must leave that
owner in place.
"""

from __future__ import annotations

from pathlib import Path

import duckdb
import pytest
from cryptography.fernet import Fernet
from sqlalchemy import select

from datanika.config import settings
from datanika.models.catalog_entry import CatalogEntry, CatalogEntryType
from datanika.models.connection import Connection, ConnectionDirection, ConnectionType
from datanika.models.dependency import NodeType
from datanika.models.upload import Upload, UploadStatus
from datanika.models.user import Organization
from datanika.services.catalog_service import CatalogService
from datanika.services.encryption import EncryptionService
from datanika.services.execution_service import ExecutionService
from datanika.services.file_upload_service import FileUploadService
from datanika.tasks.upload_tasks import _sync_catalog_after_upload, run_upload

_FIXTURES = Path(__file__).resolve().parents[2] / "docs" / "fixtures" / "first-run"
_ORDERS = (_FIXTURES / "orders.csv").read_bytes()


@pytest.fixture
def upload_env(db_session, tmp_path, monkeypatch):
    key = Fernet.generate_key().decode()
    monkeypatch.setattr(settings, "file_uploads_dir", str(tmp_path / "uploads"))
    monkeypatch.setattr(settings, "dlt_pipelines_dir", str(tmp_path / "dlt"))
    monkeypatch.setattr(settings, "dbt_projects_dir", str(tmp_path / "dbt"))
    monkeypatch.setattr(settings, "credential_encryption_key", key)

    encryption = EncryptionService(key)
    org = Organization(name="Acme", slug=f"acme-1796-child-{tmp_path.name[-12:]}")
    db_session.add(org)
    db_session.flush()

    files = FileUploadService(settings.file_uploads_dir)
    uploaded = files.save_file(db_session, org.id, "orders.csv", _ORDERS)
    source = Connection(
        org_id=org.id,
        name="uploaded csv",
        connection_type=ConnectionType.CSV,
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
        name="First Run Orders",
        source_connection_id=source.id,
        destination_connection_id=destination.id,
        dlt_config={"uploaded_file_id": uploaded.id},
        status=UploadStatus.DRAFT,
    )
    db_session.add(upload)
    db_session.flush()
    return {
        "session": db_session,
        "org": org,
        "encryption": encryption,
        "source": source,
        "destination": destination,
        "destination_path": destination_path,
        "upload": upload,
    }


def test_shared_dataset_sync_does_not_steal_another_uploads_child_table(upload_env):
    run = ExecutionService().create_run(
        upload_env["session"], upload_env["org"].id, NodeType.UPLOAD, upload_env["upload"].id
    )
    run_upload(
        run.id,
        upload_env["org"].id,
        session=upload_env["session"],
        encryption=upload_env["encryption"],
    )
    upload_env["session"].refresh(run)
    assert run.status.value == "success", run.error_message

    other = Upload(
        org_id=upload_env["org"].id,
        name="Other Shared Upload",
        source_connection_id=upload_env["source"].id,
        destination_connection_id=upload_env["destination"].id,
        dlt_config={"table_name": "orders__items"},
        status=UploadStatus.DRAFT,
    )
    upload_env["session"].add(other)
    upload_env["session"].flush()

    with duckdb.connect(str(upload_env["destination_path"])) as connection:
        connection.execute("CREATE TABLE first_run_orders.orders__items AS SELECT 1 AS sku")

    CatalogService.upsert_entry(
        upload_env["session"],
        upload_env["org"].id,
        entry_type=CatalogEntryType.SOURCE_TABLE,
        origin_type=NodeType.UPLOAD,
        origin_id=other.id,
        table_name="orders__items",
        schema_name="first_run_orders",
        dataset_name="first_run_orders",
        columns=[{"name": "sku"}],
        connection_id=upload_env["destination"].id,
    )

    destination_config = upload_env["encryption"].decrypt(
        upload_env["destination"].config_encrypted
    )
    _sync_catalog_after_upload(
        upload_env["session"],
        upload_env["org"].id,
        upload_env["upload"],
        upload_env["destination"],
        destination_config,
        "first_run_orders",
    )

    owned = (
        upload_env["session"]
        .scalars(
            select(CatalogEntry).where(
                CatalogEntry.org_id == upload_env["org"].id,
                CatalogEntry.table_name == "orders__items",
                CatalogEntry.entry_type == CatalogEntryType.SOURCE_TABLE,
                CatalogEntry.deleted_at.is_(None),
            )
        )
        .one()
    )
    assert owned.origin_id == other.id, (
        f"catalog sync reassigned orders__items from upload {other.id} to {owned.origin_id}"
    )
