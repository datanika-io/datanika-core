"""SharePoint source (core#1730).

Recorded Graph responses stand in for a tenant. A list delta lands rows, and a
second delta does not duplicate an unchanged item. A library file of csv, jsonl,
parquet, and excel lands its rows.
"""

import io
import json

import duckdb
import openpyxl
import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from datanika.services.dlt_runner import DltRunnerService

_SECRET = "sp-secret-marker"
_SITE = "contoso.sharepoint.com,aaa,bbb"
_NEXT = "https://graph.microsoft.com/v1.0/sites/site/lists/Tasks/items/delta?skiptoken=p2"
_DELTA = "https://graph.microsoft.com/v1.0/sites/site/lists/Tasks/items/delta?token=stored"


def _config(**extra: str) -> dict:
    base = {
        "tenant_id": "tenant-1",
        "client_id": "client-1",
        "client_secret": _SECRET,
        "site_id": _SITE,
    }
    base.update(extra)
    return base


def _item(item_id: str, title: str, *, field_id: str | None = None) -> dict:
    fields = {"Title": title}
    if field_id is not None:
        fields["id"] = field_id
    return {"id": item_id, "fields": fields}


def _script(monkeypatch, responder):
    seen: list[tuple[str, str, dict, dict]] = []

    def fake(method: str, url: str, *, headers=None, form=None):
        seen.append((method, url, dict(headers or {}), dict(form or {})))
        if "oauth2/v2.0/token" in url:
            return 200, b'{"access_token":"token-1"}'
        status, body = responder(url)
        if isinstance(body, bytes):
            return status, body
        return status, json.dumps(body).encode()

    monkeypatch.setattr("datanika.services.sharepoint.http_call", fake)
    return seen


def _load(tmp_path, source: dict, dlt_config: dict) -> None:
    DltRunnerService(pipelines_dir=str(tmp_path / "pipes")).execute(
        pipeline_id=9,
        source_type="sharepoint",
        source_config=source,
        destination_type="duckdb",
        destination_config={"path": str(tmp_path / "dest.duckdb")},
        dlt_config=dlt_config,
        dataset_name="probe",
        pipeline_name="sharepoint_probe",
    )


def _counts(tmp_path, table: str) -> list[tuple[str, int]]:
    connection = duckdb.connect(str(tmp_path / "dest.duckdb"), read_only=True)
    try:
        rows = connection.execute(
            f'SELECT CAST(id AS VARCHAR), COUNT(*) FROM probe."{table}" GROUP BY 1 ORDER BY 1'
        ).fetchall()
    finally:
        connection.close()
    return [(row[0], row[1]) for row in rows]


def _file_bytes(kind: str) -> tuple[str, bytes]:
    if kind == "csv":
        return "data.csv", b"id,name\n1,alpha\n2,beta\n"
    if kind == "jsonl":
        return "data.jsonl", b'{"id":"1","name":"alpha"}\n{"id":"2","name":"beta"}\n'
    if kind == "parquet":
        buffer = io.BytesIO()
        pq.write_table(pa.table({"id": ["1", "2"], "name": ["alpha", "beta"]}), buffer)
        return "data.parquet", buffer.getvalue()
    workbook = openpyxl.Workbook()
    sheet = workbook.active
    sheet.title = "Sheet1"
    sheet.append(["id", "name"])
    sheet.append(["1", "alpha"])
    sheet.append(["2", "beta"])
    buffer = io.BytesIO()
    workbook.save(buffer)
    workbook.close()
    return "data.xlsx", buffer.getvalue()


class TestSharePointList:
    def test_a_list_delta_lands_rows_and_a_second_delta_does_not_duplicate(
        self, tmp_path, monkeypatch
    ):
        pages = {
            _NEXT: {"value": [_item("2", "Beta")], "@odata.deltaLink": _DELTA},
            _DELTA: {"value": [_item("1", "Alpha")], "@odata.deltaLink": _DELTA},
        }

        def respond(url: str):
            if url in pages:
                return 200, pages[url]
            if "/items/delta" in url:
                return 200, {
                    "value": [_item("1", "Alpha", field_id="from-fields")],
                    "@odata.nextLink": _NEXT,
                }
            raise AssertionError(url)

        seen = _script(monkeypatch, respond)
        source = _config(mode="list", list_title="Tasks")
        dlt_config = {"mode": "list", "list_title": "Tasks"}
        _load(tmp_path, source, dlt_config)

        assert _counts(tmp_path, "tasks") == [("1", 1), ("2", 1)]
        graph = [url for _method, url, _headers, _form in seen if "/items/delta" in url]
        assert graph[1] == _NEXT
        assert any(call[3].get("client_secret") == _SECRET for call in seen)
        assert all(
            headers.get("Authorization") == "Bearer token-1"
            for _method, url, headers, _form in seen
            if "graph.microsoft.com" in url
        )

        seen.clear()
        _load(tmp_path, source, dlt_config)

        assert [url for _method, url, _headers, _form in seen if "/items/delta" in url] == [_DELTA]
        assert _counts(tmp_path, "tasks") == [("1", 1), ("2", 1)]


class TestSharePointFiles:
    @pytest.mark.parametrize("file_type", ["csv", "jsonl", "parquet", "excel"])
    def test_a_library_file_lands_its_rows(self, tmp_path, monkeypatch, file_type):
        filename, payload = _file_bytes(file_type)

        def respond(url: str):
            if url.endswith("/content"):
                return 200, payload
            if url.endswith("/children"):
                return 200, {
                    "value": [
                        {
                            "id": "item-1",
                            "name": filename,
                            "file": {},
                            "lastModifiedDateTime": "2024-06-01T00:00:00Z",
                        }
                    ]
                }
            if url.rstrip("/").endswith("/drive"):
                return 200, {"id": "drive-1", "name": "Documents"}
            raise AssertionError(url)

        _script(monkeypatch, respond)
        _load(
            tmp_path,
            _config(mode="files", folder_path="reports", file_type=file_type, table_name="rows"),
            {
                "mode": "files",
                "folder_path": "reports",
                "file_type": file_type,
                "table_name": "rows",
            },
        )

        assert _counts(tmp_path, "rows") == [("1", 1), ("2", 1)]
        connection = duckdb.connect(str(tmp_path / "dest.duckdb"), read_only=True)
        try:
            names = connection.execute(
                'SELECT DISTINCT "_dlt_file_name" FROM probe.rows'
            ).fetchall()
        finally:
            connection.close()
        assert names == [(filename,)]
