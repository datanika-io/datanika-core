"""Catalog sync ownership must follow the live upload and destination (core#1796)."""

from __future__ import annotations

from datetime import UTC, datetime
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
from datanika.services.encryption import EncryptionService
from datanika.services.execution_service import ExecutionService
from datanika.services.file_upload_service import FileUploadService
from datanika.tasks.upload_tasks import _sync_catalog_after_upload, run_upload

_FIXTURES = Path(__file__).resolve().parents[2] / "docs" / "fixtures" / "first-run"
_ORDERS = (_FIXTURES / "orders.csv").read_bytes()
_DATASET = "first_run_orders"


@pytest.fixture
def upload_env(db_session, tmp_path, monkeypatch):
    key = Fernet.generate_key().decode()
    monkeypatch.setattr(settings, "file_uploads_dir", str(tmp_path / "uploads"))
    monkeypatch.setattr(settings, "dlt_pipelines_dir", str(tmp_path / "dlt"))
    monkeypatch.setattr(settings, "dbt_projects_dir", str(tmp_path / "dbt"))
    monkeypatch.setattr(settings, "credential_encryption_key", key)

    encryption = EncryptionService(key)
    org = Organization(name="Acme", slug=f"acme-1796-own-{tmp_path.name[-12:]}")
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
        "tmp_path": tmp_path,
    }


def _run_first(env) -> None:
    run = ExecutionService().create_run(
        env["session"], env["org"].id, NodeType.UPLOAD, env["upload"].id
    )
    run_upload(
        run.id,
        env["org"].id,
        session=env["session"],
        encryption=env["encryption"],
    )
    env["session"].refresh(run)
    assert run.status.value == "success", run.error_message


def _orders_owner(env, *, connection_id: int | None = None) -> CatalogEntry:
    stmt = select(CatalogEntry).where(
        CatalogEntry.org_id == env["org"].id,
        CatalogEntry.table_name == "orders",
        CatalogEntry.entry_type == CatalogEntryType.SOURCE_TABLE,
        CatalogEntry.deleted_at.is_(None),
    )
    if connection_id is not None:
        stmt = stmt.where(CatalogEntry.connection_id == connection_id)
    return env["session"].scalars(stmt).one()


def _sync(env, upload, destination) -> None:
    destination_config = env["encryption"].decrypt(destination.config_encrypted)
    _sync_catalog_after_upload(
        env["session"],
        env["org"].id,
        upload,
        destination,
        destination_config,
        _DATASET,
    )


def test_sql_single_table_sync_does_not_steal_another_uploads_table(upload_env):
    _run_first(upload_env)
    other = Upload(
        org_id=upload_env["org"].id,
        name="SQL Customers",
        source_connection_id=upload_env["source"].id,
        destination_connection_id=upload_env["destination"].id,
        dlt_config={"mode": "single_table", "table": "customers"},
        status=UploadStatus.DRAFT,
    )
    upload_env["session"].add(other)
    upload_env["session"].flush()

    _sync(upload_env, other, upload_env["destination"])

    owned = _orders_owner(upload_env)
    assert owned.origin_id == upload_env["upload"].id, (
        f"SQL single_table sync reassigned orders from upload "
        f"{upload_env['upload'].id} to {owned.origin_id}"
    )


def test_deleted_upload_does_not_block_cataloguing_the_same_table(upload_env):
    _run_first(upload_env)
    upload_env["upload"].deleted_at = datetime.now(UTC)
    upload_env["session"].flush()

    replacement = Upload(
        org_id=upload_env["org"].id,
        name="Replacement Orders",
        source_connection_id=upload_env["source"].id,
        destination_connection_id=upload_env["destination"].id,
        dlt_config={"table_name": "orders"},
        status=UploadStatus.DRAFT,
    )
    upload_env["session"].add(replacement)
    upload_env["session"].flush()

    _sync(upload_env, replacement, upload_env["destination"])

    owned = _orders_owner(upload_env)
    assert owned.origin_id == replacement.id, (
        f"deleted upload {upload_env['upload'].id} still owns orders; "
        f"replacement {replacement.id} was not catalogued"
    )


def test_same_table_name_on_another_destination_is_still_catalogued(upload_env):
    _run_first(upload_env)

    other_path = upload_env["tmp_path"] / "other.duckdb"
    with duckdb.connect(str(other_path)) as connection:
        connection.execute(f"CREATE SCHEMA {_DATASET}")
        connection.execute(f"CREATE TABLE {_DATASET}.orders AS SELECT 1 AS order_id")

    other_destination = Connection(
        org_id=upload_env["org"].id,
        name="other warehouse",
        connection_type=ConnectionType.DUCKDB,
        direction=ConnectionDirection.DESTINATION,
        config_encrypted=upload_env["encryption"].encrypt({"path": str(other_path)}),
    )
    upload_env["session"].add(other_destination)
    upload_env["session"].flush()

    other = Upload(
        org_id=upload_env["org"].id,
        name="Other Destination Orders",
        source_connection_id=upload_env["source"].id,
        destination_connection_id=other_destination.id,
        dlt_config={"table_name": "orders"},
        status=UploadStatus.DRAFT,
    )
    upload_env["session"].add(other)
    upload_env["session"].flush()

    _sync(upload_env, other, other_destination)

    catalogued = (
        upload_env["session"]
        .scalars(
            select(CatalogEntry).where(
                CatalogEntry.org_id == upload_env["org"].id,
                CatalogEntry.table_name == "orders",
                CatalogEntry.connection_id == other_destination.id,
                CatalogEntry.entry_type == CatalogEntryType.SOURCE_TABLE,
                CatalogEntry.deleted_at.is_(None),
            )
        )
        .all()
    )
    assert catalogued, "same-named table on another destination was not catalogued"
    assert catalogued[0].origin_id == other.id


def test_sync_does_not_steal_another_uploads_legacy_null_connection_row(upload_env):
    """A later sync must leave a live upload's legacy null-connection row alone.

    Catalog sync on d3995e3 skips only rows stamped with this destination, so a
    later upload adopts the legacy row. The owner then skips the stamped row.
    """
    _run_first(upload_env)
    owned = _orders_owner(upload_env)
    owned.connection_id = None
    upload_env["session"].flush()

    other = Upload(
        org_id=upload_env["org"].id,
        name="Later Orders",
        source_connection_id=upload_env["source"].id,
        destination_connection_id=upload_env["destination"].id,
        dlt_config={"table_name": "orders"},
        status=UploadStatus.DRAFT,
    )
    upload_env["session"].add(other)
    upload_env["session"].flush()

    _sync(upload_env, other, upload_env["destination"])

    owned = _orders_owner(upload_env)
    assert owned.origin_id == upload_env["upload"].id, (
        f"later sync reassigned legacy orders from upload "
        f"{upload_env['upload'].id} to {owned.origin_id}"
    )

    _sync(upload_env, upload_env["upload"], upload_env["destination"])
    owned = _orders_owner(upload_env)
    assert owned.origin_id == upload_env["upload"].id, (
        f"owner upload {upload_env['upload'].id} did not keep orders after re-sync; "
        f"origin is {owned.origin_id}"
    )
