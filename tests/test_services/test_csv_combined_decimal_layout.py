"""A CSV column whose cells each fit decimal128 can still overflow after the layouts combine.

The scan records the widest integer part and the widest scale separately.
Each cell can fit Arrow decimal128 while the combined layout needs more than
38 digits. Capping precision at 38 and keeping that scale then fails the load
(core#1820).
"""

from __future__ import annotations

from decimal import Decimal

import pytest

from datanika.services.dlt_runner import DltRunnerService

duckdb = pytest.importorskip("duckdb", reason="CSV type probes assert against a real DuckDB")

# 20 integer digits and 1 decimal place: 21 digits, fits decimal128.
_WIDE_INTEGER = "12345678901234567890.1"
# 1 integer digit and 20 decimal places: 21 digits, fits decimal128.
_WIDE_SCALE = "1.12345678901234567890"
# Combined layout is 20 integer digits and 20 decimal places: 40 digits.


def _load_csv(tmp_path, name: str, body: str, table: str) -> str:
    source_dir = tmp_path / "src"
    source_dir.mkdir(parents=True)
    path = source_dir / name
    path.write_text(body, encoding="utf-8")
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


def test_each_wide_decimal_cell_still_loads_alone(tmp_path):
    """Positive control: each cell fits decimal128 and loads as a decimal."""
    for label, value in (("integer", _WIDE_INTEGER), ("scale", _WIDE_SCALE)):
        db_path = _load_csv(
            tmp_path / label,
            "amounts.csv",
            f"amount\n{value}\n",
            "amounts",
        )
        con = duckdb.connect(db_path, read_only=True)
        try:
            landed = con.execute("SELECT amount FROM probe.amounts").fetchone()[0]
            described = con.execute("DESCRIBE probe.amounts").fetchall()
        finally:
            con.close()
        types = {name: dtype for name, dtype, *_ in described}
        assert types["amount"].upper().startswith("DECIMAL"), (
            f"{label} cell landed as {types['amount']}"
        )
        assert Decimal(str(landed)) == Decimal(value)


def test_combined_decimal_layout_beyond_precision_still_loads(tmp_path):
    db_path = _load_csv(
        tmp_path,
        "amounts.csv",
        f"amount\n{_WIDE_INTEGER}\n{_WIDE_SCALE}\n",
        "amounts",
    )
    con = duckdb.connect(db_path, read_only=True)
    try:
        rows = con.execute("SELECT amount FROM probe.amounts ORDER BY amount").fetchall()
    finally:
        con.close()
    landed = [Decimal(str(row[0])) for row in rows]
    assert landed == [Decimal(_WIDE_SCALE), Decimal(_WIDE_INTEGER)], (
        "combined decimal layout dropped or changed a cell that fitted decimal128 alone"
    )


def _column_type(db_path: str, table: str, column: str) -> str:
    con = duckdb.connect(db_path, read_only=True)
    try:
        rows = con.execute(f"DESCRIBE probe.{table}").fetchall()
    finally:
        con.close()
    types = {name: dtype for name, dtype, *_ in rows}
    return types[column]


def test_zero_beside_scale_38_stays_decimal(tmp_path):
    """Integer ``0`` must not add an integer digit that scale 38 cannot spare.

    On 49d7124 ``_csv_decimal_parts("0")`` recorded integer digits 1, so
    ``0`` beside ``1e-38`` became layout (1, 38) and the column landed as text.
    """
    db_path = _load_csv(
        tmp_path,
        "amounts.csv",
        "amount\n0\n1e-38\n",
        "amounts",
    )
    con = duckdb.connect(db_path, read_only=True)
    try:
        rows = con.execute("SELECT amount FROM probe.amounts ORDER BY amount").fetchall()
    finally:
        con.close()
    assert _column_type(db_path, "amounts", "amount").upper().startswith("DECIMAL"), (
        "zero beside a scale-38 decimal demoted a column that still fits decimal128"
    )
    landed = [Decimal(str(row[0])) for row in rows]
    assert landed == [Decimal("0"), Decimal("1e-38")]


def test_positive_exponent_zero_beside_wide_scale_stays_decimal(tmp_path):
    """``0E+20`` is zero. Counting 21 integer digits demotes a fitting column."""
    wide_scale = "1.123456789012345678"
    db_path = _load_csv(
        tmp_path,
        "amounts.csv",
        f"amount\n0E+20\n{wide_scale}\n",
        "amounts",
    )
    con = duckdb.connect(db_path, read_only=True)
    try:
        rows = con.execute("SELECT amount FROM probe.amounts ORDER BY amount").fetchall()
    finally:
        con.close()
    assert _column_type(db_path, "amounts", "amount").upper().startswith("DECIMAL"), (
        "0E+20 beside a wide-scale decimal demoted a column that still fits decimal128"
    )
    landed = [Decimal(str(row[0])) for row in rows]
    assert landed == [Decimal("0"), Decimal(wide_scale)]
