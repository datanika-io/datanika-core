"""CSV reader regressions from Bugbot on core#1800 / PR 1801.

The first-run fixture amounts are all Decimal, so that load converting to
Arrow does not prove a mixed numeric column, a boolean column, or a spaced
text cell. Each test here loads a real CSV through ``DltRunnerService.execute``
into DuckDB and reads the destination back.
"""

from __future__ import annotations

import gc
import weakref
from decimal import Decimal
from unittest.mock import patch

import pandas as pd
import pytest

from datanika.services import dlt_runner
from datanika.services.dlt_runner import DltRunnerService

duckdb = pytest.importorskip("duckdb", reason="CSV type probes assert against a real DuckDB")


def _load_csv(tmp_path, name: str, body: str, table: str) -> str:
    source_dir = tmp_path / "src"
    source_dir.mkdir(parents=True)
    (source_dir / name).write_text(body, encoding="utf-8")
    db_path = str(tmp_path / "scratch.duckdb")
    runner = DltRunnerService(pipelines_dir=str(tmp_path / "dlt"))
    runner.execute(
        pipeline_id=1,
        source_type="csv",
        source_config={},
        destination_type="duckdb",
        destination_config={"path": db_path},
        dlt_config={
            "write_disposition": "replace",
            "bucket_url": str(source_dir),
            "table_name": table,
        },
        dataset_name="probe",
        run_id=1,
    )
    return db_path


def test_mixed_numeric_csv_column_loads_through_arrow(tmp_path):
    """``10`` beside ``5.50``, and a number beside text, must both land.

    Per-cell coerce on 6f8b13f yields ``int`` next to ``Decimal`` or ``str``.
    Arrow then refuses the object column and the load fails.
    """
    mixed_db = _load_csv(
        tmp_path / "mixed",
        "amounts.csv",
        "amount\n10\n5.50\n",
        "amounts",
    )
    con = duckdb.connect(mixed_db, read_only=True)
    try:
        rows = con.execute("SELECT amount FROM probe.amounts ORDER BY amount").fetchall()
    finally:
        con.close()
    assert [Decimal(str(row[0])) for row in rows] == [Decimal("5.50"), Decimal("10")]

    beside_db = _load_csv(
        tmp_path / "beside",
        "values.csv",
        "value\n10\npending\n",
        "values",
    )
    con = duckdb.connect(beside_db, read_only=True)
    try:
        rows = con.execute('SELECT value FROM probe."values" ORDER BY value').fetchall()
    finally:
        con.close()
    assert [row[0] for row in rows] == ["10", "pending"]


def test_csv_boolean_column_lands_as_bool(tmp_path):
    """The previous pandas reader inferred ``true``/``false`` as bool."""
    db_path = _load_csv(
        tmp_path,
        "flags.csv",
        "paid\ntrue\nfalse\n",
        "flags",
    )
    con = duckdb.connect(db_path, read_only=True)
    try:
        col_type = con.execute("DESCRIBE probe.flags").fetchall()
        rows = con.execute("SELECT paid FROM probe.flags ORDER BY paid").fetchall()
    finally:
        con.close()
    types = {name: dtype for name, dtype, *_ in col_type if name == "paid"}
    assert types["paid"].upper() == "BOOLEAN", f"paid landed as {types['paid']}"
    assert [row[0] for row in rows] == [False, True]


def test_csv_column_keeps_one_type_across_chunks(tmp_path):
    """A decimal on row 1001 must not change the Arrow type of an int chunk.

    ``read_csv_preserving_decimals`` yields one coerced frame per 1000 rows.
    On 4b4a2e2d the first chunk is int64 and the second is decimal128, and
    extract fails with ArrowInvalid.
    """
    rows = ["amount"] + ["10"] * 1000 + ["5.50"]
    db_path = _load_csv(tmp_path, "amounts.csv", "\n".join(rows) + "\n", "amounts")
    con = duckdb.connect(db_path, read_only=True)
    try:
        landed = con.execute(
            "SELECT count(*), min(amount), max(amount) FROM probe.amounts"
        ).fetchone()
        kinds = {
            type(row[0]).__name__
            for row in con.execute("SELECT amount FROM probe.amounts").fetchall()
        }
    finally:
        con.close()
    assert landed[0] == 1001
    assert Decimal(str(landed[1])) == Decimal("5.50")
    assert Decimal(str(landed[2])) == Decimal("10")
    assert kinds <= {"Decimal"}


def test_csv_decimal_keeps_precision_above_default_context(tmp_path):
    """A decimal that fits Arrow decimal128 must load even past 28 digits.

    On 98e895b, ``Decimal.quantize`` uses the process default precision of 28
    and raises InvalidOperation for a 31-digit value.
    """
    value = "123456789012345678901234567890.12"
    db_path = _load_csv(
        tmp_path,
        "precise.csv",
        f"amount\n{value}\n",
        "precise",
    )
    con = duckdb.connect(db_path, read_only=True)
    try:
        landed = con.execute("SELECT amount FROM probe.precise").fetchone()
    finally:
        con.close()
    assert Decimal(str(landed[0])) == Decimal(value)


def test_csv_text_keeps_surrounding_spaces(tmp_path):
    """The previous pandas reader kept surrounding spaces and whitespace-only cells."""
    db_path = _load_csv(
        tmp_path,
        "notes.csv",
        "name,note\n Ada ,  keep  \nGrace,  \n",
        "notes",
    )
    con = duckdb.connect(db_path, read_only=True)
    try:
        rows = con.execute("SELECT name, note FROM probe.notes ORDER BY name").fetchall()
    finally:
        con.close()
    assert rows == [(" Ada ", "  keep  "), ("Grace", "  ")]


def test_csv_type_scan_does_not_hold_the_whole_file_at_first_yield(tmp_path):
    """A 2500-row CSV must not keep a 2500-row frame alive at the first load chunk.

    On 27c54b5 the type scan is one unchunked ``pd.read_csv``, ``_csv_column_scan``
    copies every cell, and that 2500-row frame stays in scope while the first
    1000-row load chunk is yielded. A chunked-only control leaves 0 such frames.
    """
    row_count = 2500
    source_dir = tmp_path / "src"
    source_dir.mkdir()
    csv_path = source_dir / "wide.csv"
    csv_path.write_text(
        "id\n" + "\n".join(str(i) for i in range(row_count)) + "\n",
        encoding="utf-8",
    )

    with csv_path.open(encoding="utf-8") as handle:
        control = pd.read_csv(handle, dtype=str)
    assert len(control) == row_count

    live_full_reads: list[weakref.ref] = []
    first_yield_live_full: dict[str, int | None] = {"n": None}
    first_yield_rows: dict[str, int | None] = {"n": None}
    real_read = pd.read_csv
    real_coerce = dlt_runner._coerce_csv_frame

    def spy_read(*args, **kwargs):
        result = real_read(*args, **kwargs)
        if "chunksize" not in kwargs:
            live_full_reads.append(weakref.ref(result))
        return result

    def spy_coerce(frame, *args, **kwargs):
        coerced = real_coerce(frame, *args, **kwargs)
        if first_yield_rows["n"] is None:
            gc.collect()
            first_yield_rows["n"] = len(coerced)
            first_yield_live_full["n"] = sum(
                1 for ref in live_full_reads if ref() is not None and len(ref()) == row_count
            )
        return coerced

    db_path = str(tmp_path / "scratch.duckdb")
    runner = DltRunnerService(pipelines_dir=str(tmp_path / "dlt"))
    with (
        patch.object(pd, "read_csv", spy_read),
        patch.object(dlt_runner, "_coerce_csv_frame", spy_coerce),
    ):
        runner.execute(
            pipeline_id=1,
            source_type="csv",
            source_config={},
            destination_type="duckdb",
            destination_config={"path": db_path},
            dlt_config={
                "write_disposition": "replace",
                "bucket_url": str(source_dir),
                "table_name": "wide",
            },
            dataset_name="probe",
            run_id=1,
        )

    con = duckdb.connect(db_path, read_only=True)
    try:
        landed = con.execute("SELECT count(*) FROM probe.wide").fetchone()[0]
    finally:
        con.close()
    assert landed == row_count
    assert first_yield_rows["n"] == 1000
    assert first_yield_live_full["n"] == 0
