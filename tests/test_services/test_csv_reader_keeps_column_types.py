"""CSV reader regressions from Bugbot on core#1800 / PR 1801.

The first-run fixture amounts are all Decimal, so that load converting to
Arrow does not prove a mixed numeric column, a boolean column, or a spaced
text cell. Each test here loads a real CSV through ``DltRunnerService.execute``
into DuckDB and reads the destination back.
"""

from __future__ import annotations

import gc
import io
import time
import weakref
from decimal import Decimal
from unittest.mock import patch

import pandas as pd
import pytest

from datanika.services import dlt_runner
from datanika.services.dlt_runner import DltRunnerService, _csv_scan_types

duckdb = pytest.importorskip("duckdb", reason="CSV type probes assert against a real DuckDB")


def _load_csv(
    tmp_path,
    name: str,
    body: str,
    table: str,
    *,
    delimiter: str | None = None,
    raw: bytes | None = None,
) -> str:
    source_dir = tmp_path / "src"
    source_dir.mkdir(parents=True)
    path = source_dir / name
    if raw is None:
        path.write_text(body, encoding="utf-8")
    else:
        path.write_bytes(raw)
    db_path = str(tmp_path / "scratch.duckdb")
    runner = DltRunnerService(pipelines_dir=str(tmp_path / "dlt"))
    dlt_config = {
        "write_disposition": "replace",
        "bucket_url": str(source_dir),
        "table_name": table,
    }
    if delimiter is not None:
        dlt_config["delimiter"] = delimiter
    runner.execute(
        pipeline_id=1,
        source_type="csv",
        source_config={},
        destination_type="duckdb",
        destination_config={"path": db_path},
        dlt_config=dlt_config,
        dataset_name="probe",
        run_id=1,
    )
    return db_path


def _column_type(db_path: str, table: str, column: str) -> str:
    con = duckdb.connect(db_path, read_only=True)
    try:
        rows = con.execute(f"DESCRIBE probe.{table}").fetchall()
    finally:
        con.close()
    types = {name: dtype for name, dtype, *_ in rows}
    return types[column]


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


def test_csv_utf8_bom_keeps_scanned_decimal_type(tmp_path):
    """A UTF-8 BOM must not hide the first header from the type scan.

    On a04493f the scan keyed ``\\ufeffamount``, the load named ``amount``,
    and the decimal column landed as VARCHAR ``'5.50'``. A no-BOM control
    landed ``DECIMAL(3,2)``.
    """
    body = "amount\n5.50\n"
    control_db = _load_csv(tmp_path / "plain", "amounts.csv", body, "amounts")
    assert _column_type(control_db, "amounts", "amount").upper().startswith("DECIMAL")

    bom_db = _load_csv(
        tmp_path / "bom",
        "amounts.csv",
        body,
        "amounts",
        raw=b"\xef\xbb\xbf" + body.encode("utf-8"),
    )
    con = duckdb.connect(bom_db, read_only=True)
    try:
        landed = con.execute("SELECT amount FROM probe.amounts").fetchone()[0]
    finally:
        con.close()
    assert _column_type(bom_db, "amounts", "amount").upper().startswith("DECIMAL")
    assert Decimal(str(landed)) == Decimal("5.50")


def test_csv_pandas_missing_tokens_keep_decimal_type(tmp_path):
    """Pandas default NA tokens must not change a decimal column's type.

    On a04493f, ``NA`` beside ``5.50`` landed ``amount`` as VARCHAR, and
    ``NaN`` beside ``5.50`` landed ``DECIMAL(38,18)`` with value
    ``5.500000000000000000``.
    """
    na_db = _load_csv(
        tmp_path / "na",
        "amounts.csv",
        "amount\nNA\n5.50\n",
        "amounts",
    )
    con = duckdb.connect(na_db, read_only=True)
    try:
        na_rows = con.execute("SELECT amount FROM probe.amounts").fetchall()
    finally:
        con.close()
    assert _column_type(na_db, "amounts", "amount").upper() == "DECIMAL(3,2)"
    assert {None if row[0] is None else Decimal(str(row[0])) for row in na_rows} == {
        None,
        Decimal("5.50"),
    }

    nan_db = _load_csv(
        tmp_path / "nan",
        "amounts.csv",
        "amount\nNaN\n5.50\n",
        "amounts",
    )
    con = duckdb.connect(nan_db, read_only=True)
    try:
        nan_rows = con.execute("SELECT amount FROM probe.amounts ORDER BY amount").fetchall()
        nan_text = con.execute("SELECT CAST(amount AS VARCHAR) FROM probe.amounts").fetchall()
    finally:
        con.close()
    assert _column_type(nan_db, "amounts", "amount").upper() == "DECIMAL(3,2)"
    assert Decimal("5.50") in {None if row[0] is None else Decimal(str(row[0])) for row in nan_rows}
    assert "5.500000000000000000" not in {row[0] for row in nan_text}


def test_csv_leading_blank_line_keeps_file_wide_types(tmp_path):
    """A leading blank line must not drop the scanned header.

    On a04493f the scan recorded no columns, pandas still named ``amount``
    and ``note``, and ``amount`` landed as VARCHAR.
    """
    db_path = _load_csv(
        tmp_path,
        "amounts.csv",
        "\namount,note\n5.50,ok\n",
        "amounts",
    )
    con = duckdb.connect(db_path, read_only=True)
    try:
        landed = con.execute("SELECT amount, note FROM probe.amounts").fetchone()
    finally:
        con.close()
    assert _column_type(db_path, "amounts", "amount").upper().startswith("DECIMAL")
    assert Decimal(str(landed[0])) == Decimal("5.50")
    assert landed[1] == "ok"


def test_csv_empty_header_uses_pandas_unnamed_column(tmp_path):
    """An empty header must type the pandas ``Unnamed: N`` column.

    On a04493f the scan keyed the empty name, pandas named ``Unnamed: 1``,
    and ``unnamed_1`` landed as VARCHAR ``'5.50'``.
    """
    db_path = _load_csv(
        tmp_path,
        "amounts.csv",
        "name,,note\nAda,5.50,ok\n",
        "amounts",
    )
    con = duckdb.connect(db_path, read_only=True)
    try:
        landed = con.execute("SELECT unnamed_1 FROM probe.amounts").fetchone()[0]
    finally:
        con.close()
    assert _column_type(db_path, "amounts", "unnamed_1").upper().startswith("DECIMAL")
    assert Decimal(str(landed)) == Decimal("5.50")


def test_csv_backslash_t_delimiter_scans_as_tab(tmp_path):
    """The form delimiter ``\\t`` must scan the same tab-separated file pandas loads.

    On a04493f extract failed with ``TypeError: "delimiter" must be a
    1-character string``. A real tab delimiter landed ``amount`` as
    ``DECIMAL(3,2)``. The English placeholder is ``, or ; or \\t — leave empty
    for comma``.
    """
    body = "amount\tnote\n5.50\tok\n"
    tab_db = _load_csv(
        tmp_path / "tab",
        "amounts.csv",
        body,
        "amounts",
        delimiter="\t",
    )
    assert _column_type(tab_db, "amounts", "amount").upper().startswith("DECIMAL")

    escaped_db = _load_csv(
        tmp_path / "escaped",
        "amounts.csv",
        body,
        "amounts",
        delimiter="\\t",
    )
    con = duckdb.connect(escaped_db, read_only=True)
    try:
        landed = con.execute("SELECT amount, note FROM probe.amounts").fetchone()
    finally:
        con.close()
    assert _column_type(escaped_db, "amounts", "amount").upper().startswith("DECIMAL")
    assert Decimal(str(landed[0])) == Decimal("5.50")
    assert landed[1] == "ok"


def test_csv_large_field_survives_the_type_scan(tmp_path):
    """A field pandas can read must not fail the stdlib type scan.

    On a04493f a 131073-character field failed extract with
    ``field larger than field limit (131072)``. pandas read that same field.
    """
    note = "x" * 131073
    db_path = _load_csv(
        tmp_path,
        "wide.csv",
        f"note,amount\n{note},5.50\n",
        "wide",
    )
    con = duckdb.connect(db_path, read_only=True)
    try:
        landed = con.execute("SELECT length(note), amount FROM probe.wide").fetchone()
    finally:
        con.close()
    assert landed[0] == 131073
    assert _column_type(db_path, "wide", "amount").upper().startswith("DECIMAL")
    assert Decimal(str(landed[1])) == Decimal("5.50")


def test_csv_duplicate_headers_keep_scanned_decimal_types(tmp_path):
    """A repeated header must type the pandas ``amount.1`` column.

    On b1bd1ad duplicate headers ``amount,amount`` landed ``amount`` as
    ``DECIMAL(3,2)`` and ``amount_1`` as VARCHAR ``'6.50'``. The scan keyed
    only ``amount``. pandas named ``amount`` and ``amount.1``.
    """
    db_path = _load_csv(
        tmp_path,
        "amounts.csv",
        "amount,amount\n5.50,6.50\n",
        "amounts",
    )
    con = duckdb.connect(db_path, read_only=True)
    try:
        landed = con.execute("SELECT amount, amount_1 FROM probe.amounts").fetchone()
    finally:
        con.close()
    assert _column_type(db_path, "amounts", "amount").upper().startswith("DECIMAL")
    assert _column_type(db_path, "amounts", "amount_1").upper().startswith("DECIMAL")
    assert Decimal(str(landed[0])) == Decimal("5.50")
    assert Decimal(str(landed[1])) == Decimal("6.50")


def test_csv_extra_leading_field_keeps_aligned_column_types(tmp_path):
    """An extra leading field must not shift scanned kinds off the load columns.

    On b1bd1ad a row ``idx,5.50,paid`` under headers ``amount,note`` failed
    extract with ``decimal.ConversionSyntax``. pandas used ``idx`` as the
    index and kept ``amount`` ``5.50`` and ``note`` ``paid``.
    """
    control_db = _load_csv(
        tmp_path / "aligned",
        "rows.csv",
        "amount,note\n5.50,paid\n",
        "rows",
    )
    assert _column_type(control_db, "rows", "amount").upper().startswith("DECIMAL")

    db_path = _load_csv(
        tmp_path / "extra",
        "rows.csv",
        "amount,note\nidx,5.50,paid\n",
        "rows",
    )
    con = duckdb.connect(db_path, read_only=True)
    try:
        landed = con.execute("SELECT amount, note FROM probe.rows").fetchone()
    finally:
        con.close()
    assert _column_type(db_path, "rows", "amount").upper().startswith("DECIMAL")
    assert Decimal(str(landed[0])) == Decimal("5.50")
    assert landed[1] == "paid"


def test_csv_scientific_notation_beyond_decimal128_still_loads(tmp_path):
    """A finite scientific token that does not fit decimal128 must still load.

    On b1bd1ad ``1e38`` failed extract with ``InvalidOperation``. Control
    ``1e2`` landed ``DECIMAL(3,0)`` ``100``.
    """
    control_db = _load_csv(tmp_path / "small", "amounts.csv", "amount\n1e2\n", "amounts")
    con = duckdb.connect(control_db, read_only=True)
    try:
        control = con.execute("SELECT amount FROM probe.amounts").fetchone()[0]
    finally:
        con.close()
    assert Decimal(str(control)) == Decimal("100")

    db_path = _load_csv(tmp_path / "wide", "amounts.csv", "amount\n1e38\n", "amounts")
    con = duckdb.connect(db_path, read_only=True)
    try:
        landed = con.execute("SELECT amount FROM probe.amounts").fetchone()[0]
    finally:
        con.close()
    assert landed is not None
    assert Decimal(str(landed)) == Decimal("1e38")


def test_csv_nonfinite_decimals_do_not_abort_the_load(tmp_path):
    """``inf`` and ``Infinity`` beside a decimal must not abort extract.

    On b1bd1ad both tokens beside ``5.50`` failed extract with
    ``InvalidOperation``.
    """
    for token in ("inf", "Infinity"):
        db_path = _load_csv(
            tmp_path / token,
            "amounts.csv",
            f"amount\n{token}\n5.50\n",
            "amounts",
        )
        con = duckdb.connect(db_path, read_only=True)
        try:
            rows = con.execute("SELECT amount FROM probe.amounts").fetchall()
        finally:
            con.close()
        values = [row[0] for row in rows]
        assert any(Decimal(str(value)) == Decimal("5.50") for value in values if value is not None)
        assert any(str(value).lower() in {"inf", "infinity"} for value in values)


def test_csv_decimal_scale_above_38_still_loads(tmp_path):
    """A decimal scale above 38 must not break Arrow conversion.

    On b1bd1ad ``1e-39`` failed extract with ``Scale must be a non-negative
    integer that does not exceed precision for Decimal logical type``.
    Control ``1e-38`` landed ``DECIMAL(38,38)``.
    """
    control_db = _load_csv(tmp_path / "scale38", "amounts.csv", "amount\n1e-38\n", "amounts")
    assert _column_type(control_db, "amounts", "amount").upper() == "DECIMAL(38,38)"

    db_path = _load_csv(tmp_path / "scale39", "amounts.csv", "amount\n1e-39\n", "amounts")
    con = duckdb.connect(db_path, read_only=True)
    try:
        landed = con.execute("SELECT amount FROM probe.amounts").fetchone()[0]
    finally:
        con.close()
    assert landed is not None
    assert Decimal(str(landed)) == Decimal("1e-39")


def test_csv_integer_wider_than_int64_still_loads(tmp_path):
    """An integer wider than signed 64-bit must still load.

    On b1bd1ad ``9223372036854775808`` failed with ``UINT64`` value out of
    range for ``INT64``. pandas inferred ``uint64``. Control
    ``9223372036854775807`` landed ``BIGINT``.
    """
    control_db = _load_csv(
        tmp_path / "maxint",
        "ids.csv",
        "id\n9223372036854775807\n",
        "ids",
    )
    assert _column_type(control_db, "ids", "id").upper() == "BIGINT"

    db_path = _load_csv(
        tmp_path / "uint",
        "ids.csv",
        "id\n9223372036854775808\n",
        "ids",
    )
    con = duckdb.connect(db_path, read_only=True)
    try:
        landed = con.execute("SELECT id FROM probe.ids").fetchone()[0]
    finally:
        con.close()
    assert str(landed) == "9223372036854775808"


def test_csv_duplicate_headers_reserve_later_suffix_names(tmp_path):
    """A later original header such as ``amount.1`` must keep its pandas name.

    On 9896c30 header ``amount,amount,amount.1`` was scanned as ``amount``,
    ``amount.1``, ``amount.1.1``. pandas named ``amount``, ``amount.2``,
    ``amount.1``. Load of ``5.50,6.50,7.50`` landed ``amount_2`` as VARCHAR
    ``'6.50'``. Mixed row ``5.50,paid,7.50`` landed ``amount_1`` as VARCHAR
    ``'7.50'``. Control ``amount,amount`` still landed both columns as
    ``DECIMAL(3,2)``.
    """
    control_db = _load_csv(
        tmp_path / "pair",
        "amounts.csv",
        "amount,amount\n5.50,6.50\n",
        "amounts",
    )
    assert _column_type(control_db, "amounts", "amount").upper().startswith("DECIMAL")
    assert _column_type(control_db, "amounts", "amount_1").upper().startswith("DECIMAL")

    db_path = _load_csv(
        tmp_path / "suffix",
        "amounts.csv",
        "amount,amount,amount.1\n5.50,6.50,7.50\n",
        "amounts",
    )
    con = duckdb.connect(db_path, read_only=True)
    try:
        landed = con.execute("SELECT amount, amount_2, amount_1 FROM probe.amounts").fetchone()
    finally:
        con.close()
    assert _column_type(db_path, "amounts", "amount").upper().startswith("DECIMAL")
    assert _column_type(db_path, "amounts", "amount_2").upper().startswith("DECIMAL")
    assert _column_type(db_path, "amounts", "amount_1").upper().startswith("DECIMAL")
    assert Decimal(str(landed[0])) == Decimal("5.50")
    assert Decimal(str(landed[1])) == Decimal("6.50")
    assert Decimal(str(landed[2])) == Decimal("7.50")

    mixed_db = _load_csv(
        tmp_path / "mixed",
        "amounts.csv",
        "amount,amount,amount.1\n5.50,paid,7.50\n",
        "amounts",
    )
    con = duckdb.connect(mixed_db, read_only=True)
    try:
        mixed = con.execute("SELECT amount, amount_2, amount_1 FROM probe.amounts").fetchone()
    finally:
        con.close()
    assert _column_type(mixed_db, "amounts", "amount").upper().startswith("DECIMAL")
    assert Decimal(str(mixed[0])) == Decimal("5.50")
    assert mixed[1] == "paid"
    assert _column_type(mixed_db, "amounts", "amount_1").upper().startswith("DECIMAL")
    assert Decimal(str(mixed[2])) == Decimal("7.50")


def test_csv_integer_beyond_python_digit_limit_still_loads(tmp_path):
    """A digit string longer than Python's int conversion limit must still load.

    On 9896c30 a 4301-digit integer beside ``paid`` raised ``ValueError`` in
    the type scan and extract failed. Control 4300-digit integer beside
    ``paid`` loaded as VARCHAR. Control ``9223372036854775808`` beside
    ``paid`` still loaded as VARCHAR.
    """
    short_db = _load_csv(
        tmp_path / "uint",
        "ids.csv",
        "id,note\n9223372036854775808,paid\n",
        "ids",
    )
    con = duckdb.connect(short_db, read_only=True)
    try:
        short = con.execute("SELECT id, note FROM probe.ids").fetchone()
    finally:
        con.close()
    assert str(short[0]) == "9223372036854775808"
    assert short[1] == "paid"

    limit_db = _load_csv(
        tmp_path / "limit",
        "ids.csv",
        "id,note\n" + ("9" * 4300) + ",paid\n",
        "ids",
    )
    con = duckdb.connect(limit_db, read_only=True)
    try:
        limited = con.execute("SELECT id, note FROM probe.ids").fetchone()
    finally:
        con.close()
    assert str(limited[0]) == "9" * 4300
    assert limited[1] == "paid"

    db_path = _load_csv(
        tmp_path / "over",
        "ids.csv",
        "id,note\n" + ("9" * 4301) + ",paid\n",
        "ids",
    )
    con = duckdb.connect(db_path, read_only=True)
    try:
        landed = con.execute("SELECT id, note FROM probe.ids").fetchone()
    finally:
        con.close()
    assert str(landed[0]) == "9" * 4301
    assert landed[1] == "paid"


def test_csv_multi_character_delimiter_keeps_scanned_decimal_type(tmp_path):
    """A delimiter longer than one character must still type-scan and load.

    On 2601e64 delimiter ``::`` failed extract with
    ``TypeError: "delimiter" must be a 1-character string``. ``csv.reader``
    rejects that delimiter. pandas 2.3.3 ``read_csv(..., sep="::")`` parses
    the columns. Control comma delimiter still landed ``amount`` as
    ``DECIMAL(3,2)``.
    """
    control_db = _load_csv(
        tmp_path / "comma",
        "amounts.csv",
        "amount,note\n5.50,paid\n",
        "amounts",
    )
    assert _column_type(control_db, "amounts", "amount").upper().startswith("DECIMAL")

    db_path = _load_csv(
        tmp_path / "multi",
        "amounts.csv",
        "amount::note\n5.50::paid\n",
        "amounts",
        delimiter="::",
    )
    con = duckdb.connect(db_path, read_only=True)
    try:
        landed = con.execute("SELECT amount, note FROM probe.amounts").fetchone()
    finally:
        con.close()
    assert _column_type(db_path, "amounts", "amount").upper().startswith("DECIMAL")
    assert Decimal(str(landed[0])) == Decimal("5.50")
    assert landed[1] == "paid"


def test_csv_multi_character_quoted_fields_follow_pandas(tmp_path):
    """Quoted cells on a regex delimiter must match pandas, including the quotes.

    On e4cd758 the scan stripped quotes and kept ``paid::ok`` in one field.
    pandas 2.3.3 ``sep="::"`` split that quoted cell and kept the quote
    characters, so coercion raised ``decimal.ConversionSyntax``. Control
    unquoted ``::`` still landed ``amount`` as ``DECIMAL(3,2)``.
    """
    control_db = _load_csv(
        tmp_path / "plain",
        "amounts.csv",
        "amount::note\n5.50::paid\n",
        "amounts",
        delimiter="::",
    )
    assert _column_type(control_db, "amounts", "amount").upper().startswith("DECIMAL")

    quoted_delim = _load_csv(
        tmp_path / "quoted_delim",
        "amounts.csv",
        'amount::note\n5.50::"paid::ok"\n',
        "amounts",
        delimiter="::",
    )
    con = duckdb.connect(quoted_delim, read_only=True)
    try:
        landed = con.execute("SELECT amount, note FROM probe.amounts").fetchone()
    finally:
        con.close()
    assert landed == ('"paid', 'ok"')

    quoted_decimal = _load_csv(
        tmp_path / "quoted_decimal",
        "amounts.csv",
        'amount::note\n"5.50"::paid\n',
        "amounts",
        delimiter="::",
    )
    con = duckdb.connect(quoted_decimal, read_only=True)
    try:
        landed = con.execute("SELECT amount, note FROM probe.amounts").fetchone()
    finally:
        con.close()
    assert _column_type(quoted_decimal, "amounts", "amount").upper() == "VARCHAR"
    assert landed == ('"5.50"', "paid")


def test_csv_whitespace_and_regex_delimiters_keep_scanned_decimal_type(tmp_path):
    """``\\s+`` and ``:+`` must type-scan the same columns pandas loads.

    On e4cd758 those scans did not yield the pandas rows, and ``amount``
    landed as ``VARCHAR``. Control comma delimiter still landed
    ``DECIMAL(3,2)``.
    """
    control_db = _load_csv(
        tmp_path / "comma",
        "amounts.csv",
        "amount,note\n5.50,paid\n",
        "amounts",
    )
    assert _column_type(control_db, "amounts", "amount").upper().startswith("DECIMAL")

    spaces = _load_csv(
        tmp_path / "spaces",
        "amounts.csv",
        "amount  note\n5.50  paid\n",
        "amounts",
        delimiter=r"\s+",
    )
    assert _column_type(spaces, "amounts", "amount").upper().startswith("DECIMAL")

    colons = _load_csv(
        tmp_path / "colons",
        "amounts.csv",
        "amount:::note\n5.50:::paid\n",
        "amounts",
        delimiter=":+",
    )
    assert _column_type(colons, "amounts", "amount").upper().startswith("DECIMAL")


def test_csv_zero_width_regex_delimiter_follows_pandas_split(tmp_path):
    """Delimiter ``||`` is a zero-width regex. The scan must split like pandas.

    On e4cd758 the scan ignored that match and never split the file. pandas
    2.3.3 split every character. Control delimiter ``::`` still landed
    ``amount`` as ``DECIMAL(3,2)``.
    """
    control_db = _load_csv(
        tmp_path / "plain",
        "amounts.csv",
        "amount::note\n5.50::paid\n",
        "amounts",
        delimiter="::",
    )
    assert _column_type(control_db, "amounts", "amount").upper().startswith("DECIMAL")

    kinds, _layouts = _csv_scan_types(io.BytesIO(b"a||b\n1||2\n"), sep="||")
    assert "a" in kinds
    assert "b" in kinds

    db_path = _load_csv(
        tmp_path / "pipes",
        "amounts.csv",
        "a||b\n1||2\n",
        "amounts",
        delimiter="||",
    )
    con = duckdb.connect(db_path, read_only=True)
    try:
        columns = [row[0] for row in con.execute("DESCRIBE probe.amounts").fetchall()]
        landed = con.execute("SELECT * FROM probe.amounts").fetchone()
    finally:
        con.close()
    assert "a" in columns
    assert "b" in columns
    values = {str(value) for value in landed}
    assert "1" in values
    assert "2" in values


def test_csv_whitespace_delimiter_quoted_fields_follow_pandas(tmp_path):
    r"""Delimiter ``\s+`` uses the pandas C engine, which keeps a quoted field.

    On fa12480 the scan split with ``line.split()`` and treated spaces inside
    quotes as separators. pandas 2.3.3 kept the quoted field and stripped the
    quotes, so ``amount`` landed as ``VARCHAR``. Control unquoted ``\s+``
    still landed ``DECIMAL(3,2)``.
    """
    control_db = _load_csv(
        tmp_path / "plain",
        "amounts.csv",
        "amount note\n5.50 paid\n6.50 unpaid\n",
        "amounts",
        delimiter=r"\s+",
    )
    assert _column_type(control_db, "amounts", "amount").upper().startswith("DECIMAL")

    quoted_note = _load_csv(
        tmp_path / "quoted_note",
        "amounts.csv",
        'amount note\n5.50 "paid ok"\n',
        "amounts",
        delimiter=r"\s+",
    )
    con = duckdb.connect(quoted_note, read_only=True)
    try:
        landed = con.execute("SELECT amount, note FROM probe.amounts").fetchone()
    finally:
        con.close()
    assert _column_type(quoted_note, "amounts", "amount").upper().startswith("DECIMAL")
    assert Decimal(str(landed[0])) == Decimal("5.50")
    assert landed[1] == "paid ok"

    quoted_decimal = _load_csv(
        tmp_path / "quoted_decimal",
        "amounts.csv",
        'amount note\n"5.50" paid\n',
        "amounts",
        delimiter=r"\s+",
    )
    con = duckdb.connect(quoted_decimal, read_only=True)
    try:
        landed = con.execute("SELECT amount, note FROM probe.amounts").fetchone()
    finally:
        con.close()
    assert _column_type(quoted_decimal, "amounts", "amount").upper().startswith("DECIMAL")
    assert Decimal(str(landed[0])) == Decimal("5.50")
    assert landed[1] == "paid"

    quoted_header = _load_csv(
        tmp_path / "quoted_header",
        "amounts.csv",
        '"order amount" note\n5.50 paid\n',
        "amounts",
        delimiter=r"\s+",
    )
    con = duckdb.connect(quoted_header, read_only=True)
    try:
        columns = [row[0] for row in con.execute("DESCRIBE probe.amounts").fetchall()]
        landed = con.execute("SELECT order_amount, note FROM probe.amounts").fetchone()
    finally:
        con.close()
    assert "order_amount" in columns
    assert _column_type(quoted_header, "amounts", "order_amount").upper().startswith("DECIMAL")
    assert Decimal(str(landed[0])) == Decimal("5.50")
    assert landed[1] == "paid"


def test_csv_whitespace_delimiter_quoted_newlines_follow_pandas(tmp_path):
    r"""Delimiter ``\s+`` keeps a quoted field open across newlines.

    On 741f918 the scan closed the quoted field at each physical line, so
    ``amount`` landed as ``VARCHAR``. pandas 2.3.3 kept the quoted newline
    inside one field. Control comma CSV with a quoted newline still landed
    ``DECIMAL(3,2)``.
    """
    control_db = _load_csv(
        tmp_path / "comma",
        "amounts.csv",
        'amount,note\n5.50,"paid\nok"\n6.50,unpaid\n',
        "amounts",
    )
    assert _column_type(control_db, "amounts", "amount").upper().startswith("DECIMAL")

    quoted_note = _load_csv(
        tmp_path / "quoted_note",
        "amounts.csv",
        'amount note\n5.50 "paid\nok"\n6.50 unpaid\n',
        "amounts",
        delimiter=r"\s+",
    )
    con = duckdb.connect(quoted_note, read_only=True)
    try:
        rows = con.execute("SELECT amount, note FROM probe.amounts ORDER BY amount").fetchall()
    finally:
        con.close()
    assert _column_type(quoted_note, "amounts", "amount").upper().startswith("DECIMAL")
    assert len(rows) == 2
    assert Decimal(str(rows[0][0])) == Decimal("5.50")
    assert Decimal(str(rows[1][0])) == Decimal("6.50")
    note = str(rows[0][1]).replace("\r\n", "\n")
    assert note == "paid\nok"
    assert rows[1][1] == "unpaid"

    quoted_decimal = _load_csv(
        tmp_path / "quoted_decimal",
        "amounts.csv",
        'amount note\n"5.50\n" paid\n',
        "amounts",
        delimiter=r"\s+",
    )
    con = duckdb.connect(quoted_decimal, read_only=True)
    try:
        landed = con.execute("SELECT amount, note FROM probe.amounts").fetchone()
    finally:
        con.close()
    assert _column_type(quoted_decimal, "amounts", "amount").upper().startswith("DECIMAL")
    assert Decimal(str(landed[0]).strip()) == Decimal("5.50")
    assert landed[1] == "paid"


def test_csv_whitespace_scan_does_not_rescan_open_quoted_records():
    r"""A long quoted ``\s+`` field must be scanned in linear time.

    On ea67b44 the scan kept the unfinished record in ``pending`` and walked
    it from the start after every new line. Doubling the line count then
    took about four times as long.
    """
    lines = 8000
    body = 'amount note\n5.50 "paid\n' + ("x\n" * lines) + 'ok"\n6.50 unpaid\n'
    started = time.perf_counter()
    kinds, _layouts = _csv_scan_types(io.BytesIO(body.encode("utf-8")), sep=r"\s+")
    elapsed = time.perf_counter() - started
    assert kinds["amount"] == {"decimal"}
    assert elapsed < 1.5


def test_csv_whitespace_unclosed_quote_fails_like_pandas(tmp_path):
    r"""An unclosed ``\s+`` quote must fail the way pandas 2.3.3 does.

    On ea67b44 the scan kept the rest of the file in one field and walked
    that unfinished record again after every new line. pandas raised
    ``ParserError`` ``EOF inside string``. The load must still fail with
    that error, and the scan must not type the unfinished field.
    """
    body = 'amount note\n5.50 "paid\n' + ("x\n" * 2000) + "6.50 unpaid\n"
    started = time.perf_counter()
    with pytest.raises(pd.errors.ParserError, match="EOF inside string"):
        _csv_scan_types(io.BytesIO(body.encode("utf-8")), sep=r"\s+")
    assert time.perf_counter() - started < 1.5

    with pytest.raises(Exception, match="EOF inside string"):
        _load_csv(
            tmp_path / "unclosed",
            "amounts.csv",
            body,
            "amounts",
            delimiter=r"\s+",
        )
