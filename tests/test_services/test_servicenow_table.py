"""ServiceNow Table API source (core#1729).

A recorded client stands in for the instance. The first run lands one table
from more than one page. A later run's audit response names one of those
rows deleted, and the merge the connector configures removes it.
"""

import duckdb
import pytest

from datanika.errors import UserFacingError
from datanika.services.dlt_runner import DltRunnerService

_PASSWORD = "sn-secret-marker"
_INSTANCE = "dev12345"


def _row(sys_id: str, number: str, updated: str) -> dict:
    return {
        "sys_id": sys_id,
        "number": number,
        "sys_updated_on": updated,
    }


def _script(monkeypatch, responses: list[tuple[str, dict]]):
    """Each call consumes the next (table, body). The table is the URL's last segment."""
    pending = list(responses)
    seen: list[tuple[str, dict, tuple]] = []

    def fake(url: str, params: dict, auth: tuple) -> dict:
        table = url.rstrip("/").rsplit("/", 1)[-1]
        expected, body = pending.pop(0)
        assert table == expected, url
        seen.append((url, dict(params), auth))
        return body

    monkeypatch.setattr("datanika.services.servicenow_table.http_get", fake)
    return seen, pending


def _load(tmp_path, dlt_config: dict) -> None:
    DltRunnerService(pipelines_dir=str(tmp_path / "pipes")).execute(
        pipeline_id=9,
        source_type="servicenow",
        source_config={
            "instance": _INSTANCE,
            "username": "loader",
            "password": _PASSWORD,
            "table": "incident",
        },
        destination_type="duckdb",
        destination_config={"path": str(tmp_path / "dest.duckdb")},
        dlt_config=dlt_config,
        dataset_name="probe",
        pipeline_name="servicenow_probe",
    )


def _stored(tmp_path) -> list[str]:
    connection = duckdb.connect(str(tmp_path / "dest.duckdb"), read_only=True)
    try:
        rows = connection.execute("SELECT sys_id FROM probe.incident ORDER BY sys_id").fetchall()
    finally:
        connection.close()
    return [row[0] for row in rows]


def _query(call: tuple[str, dict, tuple]) -> str:
    return str(call[1].get("sysparm_query", ""))


class TestServiceNowTable:
    def test_a_table_lands_and_a_later_delete_removes_that_row(self, tmp_path, monkeypatch):
        first, first_left = _script(
            monkeypatch,
            [
                ("incident", {"result": [_row("aaa", "INC0001", "2024-06-01 00:00:00")]}),
                ("incident", {"result": [_row("bbb", "INC0002", "2024-06-01 01:00:00")]}),
                ("incident", {"result": []}),
                ("sys_audit_delete", {"result": []}),
            ],
        )
        config = {"table": "incident", "page_size": 1}
        _load(tmp_path, config)

        assert _stored(tmp_path) == ["aaa", "bbb"]
        incident_calls = [call for call in first if call[0].endswith("/incident")]
        assert len(incident_calls) >= 2
        assert "sys_id>aaa" in _query(incident_calls[1])
        assert all(call[2] == ("loader", _PASSWORD) for call in first)
        assert first_left == []

        second, second_left = _script(
            monkeypatch,
            [
                ("incident", {"result": []}),
                (
                    "sys_audit_delete",
                    {
                        "result": [
                            {
                                "sys_id": "audit-1",
                                "documentkey": "aaa",
                                "tablename": "incident",
                                "sys_created_on": "2024-06-01 02:00:00",
                            }
                        ]
                    },
                ),
                ("sys_audit_delete", {"result": []}),
            ],
        )
        _load(tmp_path, config)

        follow = [call for call in second if call[0].endswith("/incident")]
        assert follow, second
        follow_query = _query(follow[0])
        assert "sys_updated_on>=" in follow_query
        assert "2024-06-01 00:50:00" in follow_query
        assert "javascript:gs.nowDateTime()" in follow_query
        delete_calls = [call for call in second if call[0].endswith("/sys_audit_delete")]
        assert delete_calls
        assert "tablename=incident" in _query(delete_calls[0])
        assert second_left == []
        assert _stored(tmp_path) == ["bbb"]

    def test_a_table_api_error_is_user_facing(self, tmp_path, monkeypatch):
        class _Response:
            status_code = 401
            text = _PASSWORD

            def json(self):
                return {"error": {"message": "User Not Authenticated"}}

        class _Session:
            def get(self, url, params=None, auth=None, timeout=None):
                return _Response()

        monkeypatch.setattr(
            "datanika.services.servicenow_table.build_guarded_session",
            lambda: _Session(),
        )

        with pytest.raises(Exception) as raised:  # noqa: B017 - dlt wraps the resource
            _load(tmp_path, {"table": "incident", "page_size": 1})

        message = str(raised.value)
        assert "401" in message
        assert _PASSWORD not in message
        cause: BaseException | None = raised.value
        while cause is not None and not isinstance(cause, UserFacingError):
            cause = cause.__cause__
        assert isinstance(cause, UserFacingError)
