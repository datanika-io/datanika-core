"""ClickHouse CSV column drop must name the table the load wrote (core#1818).

ClickHouse has no schema level for a dlt dataset. The load lands in the
connection database as ``<dataset>___<table>``. Inspecting ``dataset_name``
as schema and the bare table name misses that table.
"""

from __future__ import annotations

from pathlib import Path

import pytest
from cryptography.fernet import Fernet

from datanika.config import settings
from datanika.models.connection import Connection, ConnectionDirection, ConnectionType
from datanika.models.dependency import NodeType
from datanika.models.upload import Upload, UploadStatus
from datanika.models.user import Organization
from datanika.services.catalog_service import CLICKHOUSE_DATASET_TABLE_SEPARATOR
from datanika.services.dlt_runner import DltRunnerService
from datanika.services.encryption import EncryptionService
from datanika.services.execution_service import ExecutionService
from datanika.services.file_upload_service import FileUploadService
from datanika.services.upload_service import to_dataset_name
from datanika.tasks import upload_tasks
from datanika.tasks.upload_tasks import run_upload

_FIXTURES = Path(__file__).resolve().parents[2] / "docs" / "fixtures" / "first-run"
_ORDERS = (_FIXTURES / "orders.csv").read_bytes()
_UPLOAD_NAME = "First Run Orders"
_DATABASE = "analytics"


@pytest.fixture
def clickhouse_upload_env(db_session, tmp_path, monkeypatch):
    monkeypatch.setattr(settings, "file_uploads_dir", str(tmp_path / "uploads"))
    monkeypatch.setattr(settings, "dlt_pipelines_dir", str(tmp_path / "dlt"))
    monkeypatch.setattr(settings, "dbt_projects_dir", str(tmp_path / "dbt"))

    encryption = EncryptionService(Fernet.generate_key().decode())
    org = Organization(name="Acme", slug=f"acme-1818-{tmp_path.name[-16:]}")
    db_session.add(org)
    db_session.flush()

    source = Connection(
        org_id=org.id,
        name="uploaded csv",
        connection_type=ConnectionType.CSV,
        direction=ConnectionDirection.SOURCE,
        config_encrypted=encryption.encrypt({}),
    )
    destination = Connection(
        org_id=org.id,
        name="warehouse",
        connection_type=ConnectionType.CLICKHOUSE,
        direction=ConnectionDirection.DESTINATION,
        config_encrypted=encryption.encrypt(
            {
                "host": "clickhouse.example",
                "port": 8123,
                "user": "default",
                "password": "x",
                "database": _DATABASE,
            }
        ),
    )
    db_session.add_all([source, destination])
    db_session.flush()

    files = FileUploadService(settings.file_uploads_dir)
    first = files.save_file(db_session, org.id, "orders.csv", _ORDERS)
    source.config_encrypted = encryption.encrypt({"uploaded_file_id": first.id})
    upload = Upload(
        org_id=org.id,
        name=_UPLOAD_NAME,
        source_connection_id=source.id,
        destination_connection_id=destination.id,
        dlt_config={"uploaded_file_id": first.id},
        status=UploadStatus.DRAFT,
    )
    db_session.add(upload)
    db_session.flush()
    return {
        "org": org,
        "upload": upload,
        "encryption": encryption,
        "session": db_session,
    }


def test_clickhouse_csv_drop_uses_database_and_prefixed_table(clickhouse_upload_env, monkeypatch):
    recorded: dict[str, object] = {}

    def fake_execute(self, **kwargs):
        return {"rows_loaded": 1, "load_info": None}

    def fake_drop(destination_config, destination_type, schema, table, incoming_columns):
        recorded["schema"] = schema
        recorded["table"] = table
        recorded["destination_type"] = destination_type
        recorded["database"] = destination_config.get("database")
        return []

    monkeypatch.setattr(DltRunnerService, "execute", fake_execute)
    monkeypatch.setattr(upload_tasks, "drop_replaced_file_columns", fake_drop)
    monkeypatch.setattr(upload_tasks, "_sync_catalog_after_upload", lambda *args, **kwargs: 1)

    env = clickhouse_upload_env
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

    dataset = to_dataset_name(_UPLOAD_NAME)
    expected_table = f"{dataset}{CLICKHOUSE_DATASET_TABLE_SEPARATOR}orders"
    assert recorded.get("schema") == _DATABASE, recorded
    assert recorded.get("table") == expected_table, recorded
