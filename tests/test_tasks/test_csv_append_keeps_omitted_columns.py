"""An append or merge CSV load must keep columns the new file omitted (core#1817).

``drop_replaced_file_columns`` exists so a replacement file that renamed a
column makes the old model fail. An append or merge load does not replace the
table: earlier rows still hold the omitted column. Dropping it deletes those
values.
"""

from __future__ import annotations

from pathlib import Path

import duckdb
import pytest
from cryptography.fernet import Fernet

from datanika.config import settings
from datanika.models.connection import Connection, ConnectionDirection, ConnectionType
from datanika.models.dependency import NodeType
from datanika.models.upload import Upload, UploadStatus
from datanika.models.user import Organization
from datanika.services.encryption import EncryptionService
from datanika.services.execution_service import ExecutionService
from datanika.services.file_upload_service import FileUploadService
from datanika.tasks.upload_tasks import run_upload

_FIXTURES = Path(__file__).resolve().parents[2] / "docs" / "fixtures" / "first-run"
_ORDERS = (_FIXTURES / "orders.csv").read_bytes()
_APPEND_WITHOUT_AMOUNT = b"order_id,customer_id,status,ordered_at\n2001,601,paid,2026-03-03\n"
_PAID_SUM = (
    "SELECT count(*) AS paid_order_rows, sum(amount) AS paid_sales_total "
    "FROM first_run_orders.orders WHERE status = 'paid'"
)


def _user_columns(destination_path: Path) -> set[str]:
    with duckdb.connect(str(destination_path), read_only=True) as connection:
        return {
            row[0]
            for row in connection.execute(
                "SELECT column_name FROM information_schema.columns "
                "WHERE table_schema = 'first_run_orders' AND table_name = 'orders'"
            ).fetchall()
        }


def _paid_amount_query(destination_path: Path):
    with duckdb.connect(str(destination_path), read_only=True) as connection:
        return connection.execute(_PAID_SUM).fetchone()


@pytest.fixture
def upload_env(db_session, tmp_path, monkeypatch):
    monkeypatch.setattr(settings, "file_uploads_dir", str(tmp_path / "uploads"))
    monkeypatch.setattr(settings, "dlt_pipelines_dir", str(tmp_path / "dlt"))
    monkeypatch.setattr(settings, "dbt_projects_dir", str(tmp_path / "dbt"))

    encryption = EncryptionService(Fernet.generate_key().decode())
    org = Organization(name="Acme", slug=f"acme-1817-{tmp_path.name[-16:]}")
    db_session.add(org)
    db_session.flush()

    source = Connection(
        org_id=org.id,
        name="uploaded csv",
        connection_type=ConnectionType.CSV,
        direction=ConnectionDirection.SOURCE,
        config_encrypted=encryption.encrypt({}),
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

    files = FileUploadService(settings.file_uploads_dir)
    first = files.save_file(db_session, org.id, "orders.csv", _ORDERS)
    source.config_encrypted = encryption.encrypt({"uploaded_file_id": first.id})
    upload = Upload(
        org_id=org.id,
        name="First Run Orders",
        source_connection_id=source.id,
        destination_connection_id=destination.id,
        dlt_config={"uploaded_file_id": first.id, "write_disposition": "append"},
        status=UploadStatus.DRAFT,
    )
    db_session.add(upload)
    db_session.flush()
    return {
        "org": org,
        "source": source,
        "destination": destination,
        "upload": upload,
        "files": files,
        "encryption": encryption,
        "destination_path": destination_path,
        "session": db_session,
    }


def _run(env) -> object:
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
    return run


def _replace_file(env, filename: str, content: bytes) -> None:
    uploaded = env["files"].save_file(env["session"], env["org"].id, filename, content)
    env["source"].config_encrypted = env["encryption"].encrypt({"uploaded_file_id": uploaded.id})
    env["upload"].dlt_config = {
        **(env["upload"].dlt_config or {}),
        "uploaded_file_id": uploaded.id,
        "write_disposition": "append",
    }
    env["session"].flush()


def test_append_csv_that_omits_a_column_keeps_earlier_values(upload_env):
    first = _run(upload_env)
    assert first.status.value == "success", first.error_message
    assert "amount" in _user_columns(upload_env["destination_path"])
    paid_rows, paid_total = _paid_amount_query(upload_env["destination_path"])
    assert paid_rows == 6
    assert paid_total is not None

    _replace_file(upload_env, "orders_append.csv", _APPEND_WITHOUT_AMOUNT)
    second = _run(upload_env)
    assert second.status.value == "success", second.error_message

    columns = _user_columns(upload_env["destination_path"])
    assert "amount" in columns, "append load dropped amount; earlier rows still hold that column"
    paid_rows, paid_total = _paid_amount_query(upload_env["destination_path"])
    assert paid_rows == 7
    assert paid_total is not None


def test_merge_config_csv_that_omits_a_column_keeps_earlier_values(upload_env):
    first = _run(upload_env)
    assert first.status.value == "success", first.error_message
    assert "amount" in _user_columns(upload_env["destination_path"])

    uploaded = upload_env["files"].save_file(
        upload_env["session"],
        upload_env["org"].id,
        "orders_merge.csv",
        _APPEND_WITHOUT_AMOUNT,
    )
    upload_env["source"].config_encrypted = upload_env["encryption"].encrypt(
        {"uploaded_file_id": uploaded.id}
    )
    upload_env["upload"].dlt_config = {
        "uploaded_file_id": uploaded.id,
        "table_name": "orders",
        "merge_config": {"orders": {"primary_key": "order_id"}},
    }
    upload_env["session"].flush()

    second = _run(upload_env)
    assert second.status.value == "success", second.error_message

    columns = _user_columns(upload_env["destination_path"])
    assert "amount" in columns, (
        "merge_config load dropped amount; earlier rows still hold that column"
    )
    paid_rows, paid_total = _paid_amount_query(upload_env["destination_path"])
    assert paid_rows == 7
    assert paid_total is not None
