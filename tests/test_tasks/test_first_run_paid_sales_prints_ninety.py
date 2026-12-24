"""First-run paid_sales total must print 90.00 (core#1800).

The fixture contract is 19.99 + 5.50 + 42.00 + 8.25 + 11.10 + 3.16.
A green upload row is not this check. The visible model result is.
"""

from __future__ import annotations

from decimal import Decimal
from pathlib import Path

from cryptography.fernet import Fernet

from datanika.config import settings
from datanika.models.connection import Connection, ConnectionDirection, ConnectionType
from datanika.models.dependency import NodeType
from datanika.models.transformation import Materialization, Transformation
from datanika.models.upload import Upload, UploadStatus
from datanika.models.user import Organization
from datanika.services.connection_service import ConnectionService
from datanika.services.encryption import EncryptionService
from datanika.services.execution_service import ExecutionService
from datanika.services.file_upload_service import FileUploadService
from datanika.services.transformation_compile import _to_json_safe, preview_transformation
from datanika.tasks.upload_tasks import run_upload

_FIXTURES = Path(__file__).resolve().parents[2] / "docs" / "fixtures" / "first-run"
_ORDERS = (_FIXTURES / "orders.csv").read_bytes()
_PAID_SALES = (_FIXTURES / "paid_sales.sql").read_text(encoding="utf-8")
_PAID_SUM = (
    "SELECT count(*) AS paid_order_rows, sum(amount) AS paid_sales_total "
    "FROM first_run_orders.orders WHERE status = 'paid'"
)
_CONTRACT_TOTAL = Decimal("90.00")
_FLOAT_MISS = "89.99999999999999"


def _visible_print(value) -> str:
    """UI Preview Result prints warehouse values with ``str(v)``."""
    return "" if value is None else str(value)


def _assert_contract_total(printed: str, *, surface: str) -> None:
    assert printed != _FLOAT_MISS, f"{surface} printed {_FLOAT_MISS}"
    assert Decimal(printed) == _CONTRACT_TOTAL, f"{surface} printed {printed!r}"
    assert printed == "90.00", f"{surface} printed {printed!r}; the contract figure is 90.00"


def test_first_run_paid_sales_visible_total_prints_ninety(db_session, tmp_path, monkeypatch):
    key = Fernet.generate_key().decode()
    monkeypatch.setattr(settings, "file_uploads_dir", str(tmp_path / "uploads"))
    monkeypatch.setattr(settings, "dlt_pipelines_dir", str(tmp_path / "dlt"))
    monkeypatch.setattr(settings, "dbt_projects_dir", str(tmp_path / "dbt"))
    monkeypatch.setattr(settings, "credential_encryption_key", key)

    encryption = EncryptionService(key)
    org = Organization(name="Acme", slug=f"acme-1800-{tmp_path.name[-16:]}")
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
    destination_path = tmp_path / "first_run.duckdb"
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

    run = ExecutionService().create_run(db_session, org.id, NodeType.UPLOAD, upload.id)
    run_upload(run.id, org.id, session=db_session, encryption=encryption)
    db_session.refresh(run)
    assert run.status.value == "success", run.error_message

    destination_config = encryption.decrypt(destination.config_encrypted)
    columns, rows = ConnectionService.execute_query(
        destination_config, ConnectionType.DUCKDB, _PAID_SUM
    )
    assert columns[0] == "paid_order_rows"
    paid_rows, paid_total = rows[0]
    assert paid_rows == 6
    _assert_contract_total(_visible_print(paid_total), surface="destination sum(amount)")
    api_sum = _to_json_safe(paid_total)
    _assert_contract_total(_visible_print(api_sum), surface="API destination sum")

    transformation = Transformation(
        org_id=org.id,
        name="paid_sales",
        sql_body=_PAID_SALES,
        materialization=Materialization.VIEW,
        schema_name="staging",
        destination_connection_id=destination.id,
        tests_config={},
        tags=[],
    )
    db_session.add(transformation)
    db_session.flush()

    preview = preview_transformation(
        db_session,
        org.id,
        transformation.id,
        dbt_projects_dir=settings.dbt_projects_dir,
    )
    assert preview.success, preview.error_message
    preview_cols = [col["name"] for col in preview.columns]
    total_idx = preview_cols.index("paid_sales_total")
    rows_idx = preview_cols.index("paid_order_rows")
    assert preview.rows[0][rows_idx] == 6
    api_printed = _visible_print(preview.rows[0][total_idx])
    _assert_contract_total(api_printed, surface="API Preview Result")

    compiled = preview.compiled_sql.strip().rstrip(";")
    _, preview_rows = ConnectionService.execute_query(
        destination_config,
        ConnectionType.DUCKDB,
        compiled,
    )
    ui_printed = _visible_print(preview_rows[0][total_idx])
    _assert_contract_total(ui_printed, surface="UI Preview Result")
