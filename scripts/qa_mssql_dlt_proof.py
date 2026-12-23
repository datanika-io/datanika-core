"""One SQL Server load out and one load in, on the pinned dlt, in GitHub Actions.

The job is optional and is not a pull-request check. Local Docker stays off.
Snowflake is not part of this proof.

``--check-empty`` reads a table that has no rows and must exit non-zero.
The load mode inserts one marker, loads it through dlt into SQL Server, and
reads that marker back.
"""

from __future__ import annotations

import argparse
import os
import sys
import time
from importlib.metadata import version

import dlt
import pymssql

from datanika.services.dlt_mssql_freetds import mssql_freetds

MARKER = "qa-1726-marker"
EMPTY_TABLE = "empty_dest"
LOADED_TABLE = "landed"


def _password() -> str:
    value = os.environ.get("MSSQL_SA_PASSWORD", "")
    if not value:
        raise SystemExit("MSSQL_SA_PASSWORD is unset")
    return value


def _connect(database: str, *, autocommit: bool = False):
    # CREATE DATABASE is rejected inside the transaction pymssql opens by
    # default (error 226 on Actions run 51186818544). autocommit avoids it.
    return pymssql.connect(
        server=os.environ.get("MSSQL_HOST", "127.0.0.1"),
        port=os.environ.get("MSSQL_PORT", "1433"),
        user="sa",
        password=_password(),
        database=database,
        login_timeout=5,
        timeout=30,
        autocommit=autocommit,
    )


def wait_until_ready() -> None:
    deadline = time.monotonic() + 180
    last = "not attempted"
    while time.monotonic() < deadline:
        try:
            conn = _connect("master")
            conn.close()
            return
        except Exception as exc:  # noqa: BLE001 - the server is still starting
            last = type(exc).__name__
            time.sleep(3)
    raise SystemExit(f"SQL Server did not accept a login ({last})")


def _exec(conn, sql: str, args: tuple | None = None) -> None:
    cursor = conn.cursor()
    cursor.execute(sql, args or ())
    conn.commit()


def prepare() -> None:
    conn = _connect("master", autocommit=True)
    cursor = conn.cursor()
    cursor.execute("SELECT DB_ID('qa1726')")
    if cursor.fetchone()[0] is None:
        cursor.execute("CREATE DATABASE qa1726")
    conn.close()
    conn = _connect("qa1726")
    _exec(
        conn,
        "IF OBJECT_ID('dbo.empty_dest') IS NULL "
        "CREATE TABLE dbo.empty_dest (marker nvarchar(80) NOT NULL)",
    )
    _exec(conn, "DELETE FROM dbo.empty_dest")
    _exec(
        conn,
        "IF OBJECT_ID('dbo.src_marker') IS NULL "
        "CREATE TABLE dbo.src_marker (marker nvarchar(80) NOT NULL)",
    )
    _exec(conn, "DELETE FROM dbo.src_marker")
    _exec(conn, "INSERT INTO dbo.src_marker (marker) VALUES (%s)", (MARKER,))
    conn.close()


def _rows(table: str) -> list[str]:
    if table != EMPTY_TABLE:
        raise SystemExit(f"refusing unexpected table {table!r}")
    conn = _connect("qa1726")
    cursor = conn.cursor()
    cursor.execute("SELECT marker FROM dbo.empty_dest")
    found = [str(row[0]) for row in cursor.fetchall()]
    cursor.execute("SELECT encrypt_option FROM sys.dm_exec_connections WHERE session_id = @@SPID")
    encrypt = cursor.fetchone()
    conn.close()
    print(f"pymssql_session_encrypt_option={encrypt[0] if encrypt else 'missing'}")
    return found


def require_marker(rows: list[str]) -> None:
    if rows != [MARKER]:
        raise SystemExit(f"destination rows {rows!r} are not [{MARKER!r}]")


def check_empty() -> None:
    require_marker(_rows(EMPTY_TABLE))


def load_and_read() -> None:
    password = _password()
    host = os.environ.get("MSSQL_HOST", "127.0.0.1")

    def source():
        conn = _connect("qa1726")
        cursor = conn.cursor()
        cursor.execute("SELECT marker FROM dbo.src_marker")
        for row in cursor.fetchall():
            yield {"marker": str(row[0])}
        conn.close()

    pipeline = dlt.pipeline(
        pipeline_name="qa1726",
        destination=mssql_freetds(
            credentials={
                "host": host,
                "port": int(os.environ.get("MSSQL_PORT", "1433")),
                "database": "qa1726",
                "username": "sa",
                "password": password,
                "driver": "FreeTDS",
                "query": {"encryption": "require"},
            }
        ),
        dataset_name="qa1726load",
    )
    if LOADED_TABLE != "landed":
        raise SystemExit("loaded table name drifted from the literal SQL")
    pipeline.run(source(), table_name=LOADED_TABLE)
    conn = _connect("qa1726")
    cursor = conn.cursor()
    cursor.execute("SELECT marker FROM qa1726load.landed")
    found = [str(row[0]) for row in cursor.fetchall()]
    cursor.execute("SELECT COUNT(*) FROM qa1726load.landed")
    count = int(cursor.fetchone()[0])
    conn.close()
    print(f"loaded_count={count}")
    require_marker(found)


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--check-empty", action="store_true")
    args = parser.parse_args()
    print(f"dlt {dlt.__version__}")
    print(f"pymssql {version('pymssql')}")
    wait_until_ready()
    prepare()
    if args.check_empty:
        check_empty()
        return
    load_and_read()


if __name__ == "__main__":
    try:
        main()
    except SystemExit:
        raise
    except Exception as exc:  # noqa: BLE001 - the job log is the report
        print(f"proof failed: {type(exc).__name__}: {exc}", file=sys.stderr)
        raise SystemExit(1) from None
