"""A DuckDB file written by dlt 1.21.0 still accepts one more batch (core#1724).

The fixture is the destination, baked before the loader moved off 1.21.0. It holds three loads:
a replace of a parent and its nested table, a merge, and an incremental cursor stored by
``DltRunnerService.execute`` under the stable pipeline name. The follow-up run uses a fresh
working directory, so the only place that cursor can come from is the file.

The gate asserts the old rows are still there and the new batch landed once. The control uses a
pipeline name the file has never stored, and the first batch lands again. That is the same
assertion failing.
"""

from __future__ import annotations

import hashlib
import shutil
import sqlite3
from pathlib import Path

import duckdb

from datanika.services.dlt_runner import DltRunnerService
from datanika.services.incremental_identity import incremental_pipeline_name

FIXTURE = Path(__file__).parent / "fixtures" / "dlt_1_21_0.duckdb"
FIXTURE_SHA256 = "7277a90819c26b03e4af0c3f1b570c9a825a37f92c812f7d257c40601be6e019"
DATASET = "loaded"
DLT_CONFIG = {
    "mode": "single_table",
    "table": "events",
    "incremental": {"cursor_path": "updated_at", "initial_value": 0},
    "write_disposition": "append",
}
PIPELINE_NAME = incremental_pipeline_name(
    upload_id=1724,
    source_type="sqlite",
    source_connection_id=1,
    destination_connection_id=2,
    destination_schema=DATASET,
    dlt_config=DLT_CONFIG,
)

ORDERS = [(1, "ada"), (2, "grace")]
LINES = [("book", 1), ("ink", 1), ("pen", 2)]
CUSTOMERS = [(1, "ada", "free"), (2, "grace", "pro")]
FIRST_BATCH = [(1, 10, "a"), (2, 20, "b")]
BOTH_BATCHES = [(1, 10, "a"), (2, 20, "b"), (3, 30, "c")]
FIRST_BATCH_AGAIN = [(1, 10, "a"), (1, 10, "a"), (2, 20, "b"), (2, 20, "b"), (3, 30, "c")]


def _seed(path: Path) -> None:
    con = sqlite3.connect(path)
    try:
        con.execute(
            "CREATE TABLE events (id INTEGER PRIMARY KEY, updated_at INTEGER NOT NULL, note TEXT)"
        )
        con.executemany(
            "INSERT INTO events VALUES (?, ?, ?)",
            [(1, 10, "a"), (2, 20, "b"), (3, 30, "c")],
        )
        con.commit()
    finally:
        con.close()


def _rows(dest: Path, table: str, columns: str) -> list[tuple]:
    con = duckdb.connect(str(dest), read_only=True)
    try:
        return con.execute(
            f'SELECT {columns} FROM "{DATASET}"."{table}" ORDER BY {columns}'
        ).fetchall()
    finally:
        con.close()


def _follow_up(tmp_path: Path, pipeline_name: str) -> Path:
    digest = hashlib.sha256(FIXTURE.read_bytes()).hexdigest()
    assert digest == FIXTURE_SHA256
    dest = tmp_path / "dlt_1_21_0.duckdb"
    shutil.copyfile(FIXTURE, dest)
    assert hashlib.sha256(dest.read_bytes()).hexdigest() == FIXTURE_SHA256
    _seed(tmp_path / "events.sqlite")
    DltRunnerService(pipelines_dir=str(tmp_path / "pipelines")).execute(
        pipeline_id=1,
        source_type="sqlite",
        source_config={"path": str(tmp_path / "events.sqlite")},
        destination_type="duckdb",
        destination_config={"path": str(dest)},
        dlt_config=dict(DLT_CONFIG),
        dataset_name=DATASET,
        pipeline_name=pipeline_name,
    )
    return dest


def test_the_fixture_is_the_1_21_file():
    """A stand-in file with the right name is not this gate."""
    assert hashlib.sha256(FIXTURE.read_bytes()).hexdigest() == FIXTURE_SHA256
    assert _rows(FIXTURE, "orders", "id, customer") == ORDERS
    assert _rows(FIXTURE, "orders__lines", "sku, qty") == LINES
    assert _rows(FIXTURE, "customers", "id, name, plan") == CUSTOMERS
    assert _rows(FIXTURE, "events", "id, updated_at, note") == FIRST_BATCH


def test_one_more_batch_lands_once_on_the_1_21_file(tmp_path):
    dest = _follow_up(tmp_path, PIPELINE_NAME)

    assert _rows(dest, "orders", "id, customer") == ORDERS
    assert _rows(dest, "orders__lines", "sku, qty") == LINES
    assert _rows(dest, "customers", "id, name, plan") == CUSTOMERS
    assert _rows(dest, "events", "id, updated_at, note") == BOTH_BATCHES


def test_a_new_pipeline_name_loads_the_first_batch_again(tmp_path):
    """The gate above can fail: the same file and the same batch, without the stored name."""
    dest = _follow_up(tmp_path, "upload_1724_incremental_not_the_stored_name")

    assert _rows(dest, "orders", "id, customer") == ORDERS
    assert _rows(dest, "orders__lines", "sku, qty") == LINES
    assert _rows(dest, "events", "id, updated_at, note") == FIRST_BATCH_AGAIN
