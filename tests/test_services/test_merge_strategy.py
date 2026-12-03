"""Merge strategies on a real DuckDB load (core#1728).

``write_disposition`` stays the string ``merge``. ``merge_strategy`` is optional.
Omitted, and the explicit value ``delete-insert``, are the load dlt already ran.
``scd2``, ``upsert`` and ``insert-only`` become
``{"disposition": "merge", "strategy": "<strategy>"}``. ``cdc`` is refused.

The DuckDB tests read the destination back. They do not mock ``pipeline.run`` and
they do not trust ``rows_loaded``.
"""

from __future__ import annotations

import pathlib

import duckdb
import pytest

from datanika.errors import UserFacingError
from datanika.services.dlt_runner import DltRunnerService
from datanika.services.meta_schemas import DLT_CONFIG_SCHEMA
from datanika.services.upload_service import UploadConfigError, UploadService

_UI = pathlib.Path(__file__).parents[2] / "datanika" / "ui"


def _base(**extra) -> dict:
    config = {
        "mode": "single_table",
        "table": "items",
        "write_disposition": "merge",
        "primary_key": "id",
    }
    config.update(extra)
    return config


class TestMergeStrategyValidation:
    def test_omitted_strategy_keeps_todays_merge(self):
        UploadService.validate_upload_config(_base())

    def test_explicit_delete_insert_is_valid(self):
        UploadService.validate_upload_config(_base(merge_strategy="delete-insert"))

    def test_cdc_is_refused_as_a_user_facing_error(self):
        with pytest.raises(UploadConfigError, match="cdc") as caught:
            UploadService.validate_upload_config(_base(merge_strategy="cdc"))
        assert isinstance(caught.value, UserFacingError)
        assert type(caught.value) is UploadConfigError

    def test_an_unknown_strategy_is_refused(self):
        with pytest.raises(UploadConfigError, match="merge_strategy"):
            UploadService.validate_upload_config(_base(merge_strategy="replace-rows"))

    def test_strategy_without_merge_is_refused(self):
        with pytest.raises(UploadConfigError, match="merge"):
            UploadService.validate_upload_config(
                {
                    "mode": "single_table",
                    "table": "items",
                    "write_disposition": "append",
                    "merge_strategy": "upsert",
                }
            )

    def test_upsert_requires_primary_key(self):
        config = _base(merge_strategy="upsert")
        del config["primary_key"]
        with pytest.raises(UploadConfigError, match="primary_key"):
            UploadService.validate_upload_config(config)

    def test_insert_only_requires_primary_key(self):
        config = _base(merge_strategy="insert-only")
        del config["primary_key"]
        with pytest.raises(UploadConfigError, match="primary_key"):
            UploadService.validate_upload_config(config)

    def test_upsert_refuses_merge_key(self):
        with pytest.raises(UploadConfigError, match="merge_key"):
            UploadService.validate_upload_config(_base(merge_strategy="upsert", merge_key="id"))

    def test_insert_only_refuses_merge_key(self):
        with pytest.raises(UploadConfigError, match="merge_key"):
            UploadService.validate_upload_config(
                _base(merge_strategy="insert-only", primary_key="id", merge_key="id")
            )

    def test_scd2_accepts_merge_key_without_primary_key(self):
        config = _base(merge_strategy="scd2", merge_key="id")
        del config["primary_key"]
        UploadService.validate_upload_config(config)

    def test_scd2_still_needs_one_key(self):
        config = _base(merge_strategy="scd2")
        del config["primary_key"]
        with pytest.raises(UploadConfigError, match="merge_key"):
            UploadService.validate_upload_config(config)

    def test_full_database_scd2_entry_may_omit_primary_key(self):
        UploadService.validate_upload_config(
            {
                "mode": "full_database",
                "write_disposition": "merge",
                "merge_strategy": "scd2",
                "merge_config": {"items": {"merge_key": "id"}},
            }
        )

    def test_full_database_upsert_entry_refuses_merge_key(self):
        with pytest.raises(UploadConfigError, match="merge_key"):
            UploadService.validate_upload_config(
                {
                    "mode": "full_database",
                    "write_disposition": "merge",
                    "merge_strategy": "upsert",
                    "merge_config": {"items": {"primary_key": "id", "merge_key": "id"}},
                }
            )


class TestMergeStrategySchema:
    def test_schema_documents_merge_strategy_and_not_cdc(self):
        props = DLT_CONFIG_SCHEMA["properties"]
        assert "merge_strategy" in props
        assert set(props["merge_strategy"]["enum"]) == {
            "delete-insert",
            "scd2",
            "upsert",
            "insert-only",
        }
        assert "cdc" not in props["merge_strategy"]["enum"]
        assert "merge_key" in props


def test_the_strategy_control_is_only_on_the_sql_upload_form():
    """The select lives in the SQL block that already holds write disposition."""
    hits = sorted(
        path.name
        for path in _UI.rglob("*.py")
        if "form_merge_strategy" in path.read_text(encoding="utf-8")
    )
    assert hits == ["upload_state.py", "uploads.py"]

    page = (_UI / "pages" / "uploads.py").read_text(encoding="utf-8")
    _, _, tail = page.partition("# SQL-specific fields (hidden for non-SQL sources)")
    block, _, rest = tail.partition("# Batch size")
    assert "form_merge_strategy" in block
    assert "form_merge_strategy" not in rest


def _write_source(path: pathlib.Path, rows: list[tuple[int, str]]) -> None:
    if path.exists():
        path.unlink()
    connection = duckdb.connect(str(path))
    try:
        connection.execute("CREATE TABLE items (id INTEGER, name VARCHAR)")
        connection.executemany("INSERT INTO items VALUES (?, ?)", rows)
    finally:
        connection.close()


def _config(strategy: str | None, *, primary_key: str | None = "id", merge_key: str | None = None):
    config = {
        "mode": "single_table",
        "table": "items",
        "write_disposition": "merge",
    }
    if primary_key is not None:
        config["primary_key"] = primary_key
    if strategy is not None:
        config["merge_strategy"] = strategy
    if merge_key is not None:
        config["merge_key"] = merge_key
    return config


def _load(
    tmp_path: pathlib.Path, source: pathlib.Path, dest: pathlib.Path, dlt_config: dict
) -> None:
    DltRunnerService(pipelines_dir=str(tmp_path / "pipes")).execute(
        pipeline_id=7,
        source_type="duckdb",
        source_config={"path": str(source)},
        destination_type="duckdb",
        destination_config={"path": str(dest)},
        dlt_config=dlt_config,
        dataset_name="probe",
        pipeline_name="merge_strategy_probe",
    )


def _mark_stored_rows(dest: pathlib.Path) -> None:
    """A column the next load does not send. Delete-insert drops it; upsert keeps it."""
    connection = duckdb.connect(str(dest))
    try:
        connection.execute("ALTER TABLE probe.items ADD COLUMN kept_marker VARCHAR")
        connection.execute("UPDATE probe.items SET kept_marker = 'stay'")
    finally:
        connection.close()


def _stored(dest: pathlib.Path, columns: str) -> list[tuple]:
    connection = duckdb.connect(str(dest), read_only=True)
    try:
        return connection.execute(f"SELECT {columns} FROM probe.items ORDER BY 1, 2").fetchall()
    finally:
        connection.close()


class TestMergeStrategyOnDuckDB:
    def test_omitted_strategy_delete_inserts(self, tmp_path):
        source = tmp_path / "source.duckdb"
        dest = tmp_path / "dest.duckdb"
        _write_source(source, [(1, "alpha"), (2, "beta")])
        _load(tmp_path, source, dest, _config(None))
        _mark_stored_rows(dest)
        _write_source(source, [(1, "ALPHA")])
        _load(tmp_path, source, dest, _config(None))

        rows = _stored(dest, "id, name, kept_marker")
        assert (1, "ALPHA", None) in rows
        assert (2, "beta", "stay") in rows

    def test_upsert_updates_the_stored_value(self, tmp_path):
        source = tmp_path / "source.duckdb"
        dest = tmp_path / "dest.duckdb"
        _write_source(source, [(1, "alpha"), (2, "beta")])
        _load(tmp_path, source, dest, _config("upsert"))
        _mark_stored_rows(dest)
        _write_source(source, [(1, "ALPHA")])
        _load(tmp_path, source, dest, _config("upsert"))

        rows = _stored(dest, "id, name, kept_marker")
        assert (1, "ALPHA", "stay") in rows
        assert (2, "beta", "stay") in rows

    def test_insert_only_keeps_the_stored_value_and_inserts_a_new_key(self, tmp_path):
        source = tmp_path / "source.duckdb"
        dest = tmp_path / "dest.duckdb"
        _write_source(source, [(1, "alpha")])
        _load(tmp_path, source, dest, _config("insert-only"))
        _write_source(source, [(1, "CHANGED"), (2, "beta")])
        _load(tmp_path, source, dest, _config("insert-only"))

        assert _stored(dest, "id, name") == [(1, "alpha"), (2, "beta")]

    def test_scd2_retires_the_old_row_and_inserts_the_new_one(self, tmp_path):
        source = tmp_path / "source.duckdb"
        dest = tmp_path / "dest.duckdb"
        _write_source(source, [(1, "alpha"), (2, "beta")])
        _load(tmp_path, source, dest, _config("scd2"))
        _write_source(source, [(1, "ALPHA"), (2, "beta")])
        _load(tmp_path, source, dest, _config("scd2"))

        connection = duckdb.connect(str(dest), read_only=True)
        try:
            versions = connection.execute(
                "SELECT name, _dlt_valid_to IS NULL FROM probe.items WHERE id = 1 ORDER BY name"
            ).fetchall()
        finally:
            connection.close()
        assert ("alpha", False) in versions
        assert ("ALPHA", True) in versions

    def test_scd2_merge_key_without_primary_key_retires_the_old_row(self, tmp_path):
        source = tmp_path / "source.duckdb"
        dest = tmp_path / "dest.duckdb"
        config = _config("scd2", primary_key=None, merge_key="id")
        _write_source(source, [(1, "alpha")])
        _load(tmp_path, source, dest, config)
        _write_source(source, [(1, "ALPHA")])
        _load(tmp_path, source, dest, config)

        connection = duckdb.connect(str(dest), read_only=True)
        try:
            versions = connection.execute(
                "SELECT name, _dlt_valid_to IS NULL FROM probe.items WHERE id = 1 ORDER BY name"
            ).fetchall()
        finally:
            connection.close()
        assert ("alpha", False) in versions
        assert ("ALPHA", True) in versions
