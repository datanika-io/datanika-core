"""CSV replacement must change the table the model reads (core#1796).

A new filename must not leave the previous table as the model's source.
A same-name column rename must not leave ``sum(amount)`` succeeding with
a null total.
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
_SCHEMA_CHANGE = (_FIXTURES / "orders_schema_change.csv").read_bytes()
_PAID_SUM = (
    "SELECT count(*) AS paid_order_rows, sum(amount) AS paid_sales_total "
    "FROM first_run_orders.orders WHERE status = 'paid'"
)


def _user_tables(destination_path: Path) -> dict[str, set[str]]:
    with duckdb.connect(str(destination_path), read_only=True) as connection:
        tables = [
            row[0]
            for row in connection.execute(
                "SELECT table_name FROM information_schema.tables "
                "WHERE table_schema = 'first_run_orders' AND table_type = 'BASE TABLE'"
            ).fetchall()
            if not str(row[0]).startswith("_dlt")
        ]
        out: dict[str, set[str]] = {}
        for table in tables:
            out[table] = {
                row[0]
                for row in connection.execute(
                    "SELECT column_name FROM information_schema.columns "
                    "WHERE table_schema = 'first_run_orders' AND table_name = ?",
                    [table],
                ).fetchall()
            }
        return out


def _paid_amount_query(destination_path: Path):
    with duckdb.connect(str(destination_path), read_only=True) as connection:
        return connection.execute(_PAID_SUM).fetchone()


def _assert_old_amount_query_fails(destination_path: Path) -> None:
    try:
        result = _paid_amount_query(destination_path)
    except Exception:
        return
    raise AssertionError(
        "old model query sum(amount) succeeded; a renamed column must not "
        f"leave a null or stale total as success, got {result!r}"
    )


@pytest.fixture
def upload_env(db_session, tmp_path, monkeypatch):
    monkeypatch.setattr(settings, "file_uploads_dir", str(tmp_path / "uploads"))
    monkeypatch.setattr(settings, "dlt_pipelines_dir", str(tmp_path / "dlt"))
    monkeypatch.setattr(settings, "dbt_projects_dir", str(tmp_path / "dbt"))

    encryption = EncryptionService(Fernet.generate_key().decode())
    org = Organization(name="Acme", slug=f"acme-1796-{tmp_path.name[-16:]}")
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
        dlt_config={"uploaded_file_id": first.id},
        status=UploadStatus.DRAFT,
    )
    db_session.add(upload)
    db_session.flush()
    return {
        "org": org,
        "source": source,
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
    }
    env["session"].flush()


def test_first_load_lands_orders_with_amount(upload_env):
    run = _run(upload_env)
    assert run.status.value == "success", run.error_message
    tables = _user_tables(upload_env["destination_path"])
    assert "orders" in tables
    assert "amount" in tables["orders"]
    paid_rows, paid_total = _paid_amount_query(upload_env["destination_path"])
    assert paid_rows == 6
    assert paid_total is not None


def test_new_filename_does_not_leave_the_old_table_as_the_model_source(upload_env):
    first = _run(upload_env)
    assert first.status.value == "success", first.error_message

    _replace_file(upload_env, "orders_schema_change.csv", _SCHEMA_CHANGE)
    second = _run(upload_env)
    tables = _user_tables(upload_env["destination_path"])

    # The model's source is first_run_orders.orders. A green run that writes a
    # second table and leaves orders untouched is the silent miss.
    assert "orders" in tables, tables
    assert "order_amount" in tables["orders"], tables
    assert "orders_schema_change" not in tables, tables
    _assert_old_amount_query_fails(upload_env["destination_path"])
    assert second.status.value == "success", second.error_message


def test_normalized_headers_survive_the_first_load(upload_env):
    renamed = (
        b"Order Id,Customer Id,Status,Order Amount,Ordered At\n1001,501,paid,19.99,2026-03-01\n"
    )
    _replace_file(upload_env, "orders.csv", renamed)
    run = _run(upload_env)
    assert run.status.value == "success", run.error_message
    tables = _user_tables(upload_env["destination_path"])
    assert "order_amount" in tables["orders"], tables
    assert "order_id" in tables["orders"], tables


def test_semicolon_headers_are_not_dropped_as_one_column(upload_env):
    content = b"order_id;status;amount\n1001;paid;19.99\n"
    env_upload = upload_env["upload"]
    env_upload.dlt_config = {**(env_upload.dlt_config or {}), "delimiter": ";"}
    upload_env["session"].flush()
    _replace_file(upload_env, "orders.csv", content)
    env_upload.dlt_config = {**(env_upload.dlt_config or {}), "delimiter": ";"}
    upload_env["session"].flush()
    run = _run(upload_env)
    assert run.status.value == "success", run.error_message
    tables = _user_tables(upload_env["destination_path"])
    assert "amount" in tables["orders"], tables
    assert "status" in tables["orders"], tables


def test_same_name_rename_does_not_return_a_null_total_as_success(upload_env):
    first = _run(upload_env)
    assert first.status.value == "success", first.error_message

    _replace_file(upload_env, "orders.csv", _SCHEMA_CHANGE)
    second = _run(upload_env)
    tables = _user_tables(upload_env["destination_path"])

    assert second.status.value == "success", second.error_message
    assert "order_amount" in tables["orders"], tables
    _assert_old_amount_query_fails(upload_env["destination_path"])
