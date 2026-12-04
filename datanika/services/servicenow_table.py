"""ServiceNow Table API source (core#1729).

One table, paged by ``sys_id``. When the rows carry ``sys_updated_on`` the load
is an incremental merge, and rows named in ``sys_audit_delete`` are removed.
The dlt verified-sources package is not a dependency.
"""

from datetime import datetime
from json import JSONDecodeError
from urllib.parse import urlsplit

import dlt
import requests

from datanika.errors import UserFacingError
from datanika.services.egress_guard import build_guarded_session

_CURSOR_LAG_SECONDS = 600
_MAX_PAGE_SIZE = 10000
_DELETE_TABLE = "sys_audit_delete"
_HTTP_TIMEOUT_SECONDS = 60
_INITIAL_CURSOR = datetime(1970, 1, 1)
_UPDATED = dlt.sources.incremental(
    "sys_updated_on",
    initial_value=_INITIAL_CURSOR,
    lag=_CURSOR_LAG_SECONDS,
)


def http_get(url: str, params: dict, auth: tuple[str, str]) -> dict:
    """GET one Table API page. The password stays in the auth header."""
    session = build_guarded_session()
    try:
        response = session.get(url, params=params, auth=auth, timeout=_HTTP_TIMEOUT_SECONDS)
    except requests.RequestException:
        raise UserFacingError("ServiceNow Table API could not be reached") from None
    if response.status_code >= 400:
        raise UserFacingError(f"ServiceNow Table API returned {response.status_code}")
    try:
        body = response.json()
    except JSONDecodeError:
        raise UserFacingError("ServiceNow Table API returned a response that is not JSON") from None
    result = body.get("result") if isinstance(body, dict) else None
    if not isinstance(result, list):
        raise UserFacingError("ServiceNow Table API returned a response without a result list")
    return body


def build_servicenow_source(config: dict, *, table: object, page_size: object):
    """A dlt source for one ServiceNow table."""
    instance = _required(config, "instance")
    username = _required(config, "username")
    password = _required(config, "password")
    chosen = table if isinstance(table, str) and table.strip() else config.get("table")
    table_name = _table_name(chosen)
    size = _page_size(page_size)
    base = _instance_base(instance)
    auth = (username, password)
    table_url = f"{base}/api/now/table/{table_name}"
    delete_url = f"{base}/api/now/table/{_DELETE_TABLE}"

    @dlt.resource(
        name=table_name,
        primary_key="sys_id",
        write_disposition="merge",
        columns={
            "sys_id": {"data_type": "text", "nullable": False},
            "number": {"data_type": "text", "nullable": True},
            "sys_updated_on": {"data_type": "timestamp", "nullable": True},
            "_servicenow_deleted": {
                "data_type": "bool",
                "hard_delete": True,
                "nullable": True,
            },
        },
    )
    def _table(updated=_UPDATED):
        lower = _stamp(updated.start_value)
        yield from _live_pages(table_url, auth, size, lower)
        yield from _delete_pages(delete_url, auth, size, lower, table_name)

    @dlt.source(name="servicenow")
    def _source():
        return _table

    return _source()


def _live_pages(url: str, auth: tuple[str, str], page_size: int, lower: str | None):
    def query(last_sys_id: str | None) -> str:
        parts = []
        if lower:
            parts.append(f"sys_updated_on>={lower}")
        parts.append("sys_updated_on<javascript:gs.nowDateTime()")
        if last_sys_id:
            parts.append(f"sys_id>{last_sys_id}")
        parts.append("ORDERBYsys_id")
        return "^".join(parts)

    for record in _pages(url, auth, page_size, query):
        sys_id = record.get("sys_id")
        if not isinstance(sys_id, str) or not sys_id:
            raise UserFacingError("ServiceNow page is missing sys_id")
        yield {
            **record,
            "sys_id": sys_id,
            "sys_updated_on": _parse_cursor(record.get("sys_updated_on")),
            "_servicenow_deleted": False,
        }


def _delete_pages(
    url: str,
    auth: tuple[str, str],
    page_size: int,
    lower: str | None,
    table_name: str,
):
    def query(last_sys_id: str | None) -> str:
        parts = [f"tablename={table_name}"]
        if lower:
            parts.append(f"sys_created_on>={lower}")
        if last_sys_id:
            parts.append(f"sys_id>{last_sys_id}")
        parts.append("ORDERBYsys_id")
        return "^".join(parts)

    for record in _pages(url, auth, page_size, query):
        documentkey = record.get("documentkey")
        if not isinstance(documentkey, str) or not documentkey:
            raise UserFacingError("ServiceNow delete audit is missing documentkey")
        yield {
            "sys_id": documentkey,
            "sys_updated_on": _parse_cursor(record.get("sys_created_on")),
            "_servicenow_deleted": True,
        }


def _pages(url: str, auth: tuple[str, str], page_size: int, query):
    last_sys_id = None
    while True:
        body = http_get(
            url,
            {
                "sysparm_limit": page_size,
                "sysparm_exclude_reference_link": "true",
                "sysparm_display_value": "false",
                "sysparm_query": query(last_sys_id),
            },
            auth,
        )
        rows = body["result"]
        if rows and not isinstance(rows[-1], dict):
            raise UserFacingError("ServiceNow Table API returned a row that is not an object")
        for record in rows:
            if not isinstance(record, dict):
                raise UserFacingError("ServiceNow Table API returned a row that is not an object")
            yield record
        if len(rows) < page_size:
            return
        last = rows[-1].get("sys_id")
        if not isinstance(last, str) or not last:
            raise UserFacingError("ServiceNow page is missing sys_id")
        last_sys_id = last


def _required(config: dict, key: str) -> str:
    value = config.get(key)
    if not isinstance(value, str) or not value.strip():
        raise UserFacingError(f"ServiceNow source requires '{key}'")
    return value.strip()


def _table_name(value: object) -> str:
    if not isinstance(value, str) or not value.strip():
        raise UserFacingError("ServiceNow source requires 'table'")
    name = value.strip()
    if "/" in name or "\\" in name or ".." in name:
        raise UserFacingError("ServiceNow source requires a table name")
    return name


def _page_size(value: object) -> int:
    if value is None:
        return _MAX_PAGE_SIZE
    if isinstance(value, bool) or not isinstance(value, int | str):
        raise UserFacingError("ServiceNow page_size must be a positive integer")
    if isinstance(value, str):
        if not value.isdigit():
            raise UserFacingError("ServiceNow page_size must be a positive integer")
        parsed = int(value)
    else:
        parsed = value
    if parsed < 1:
        raise UserFacingError("ServiceNow page_size must be a positive integer")
    return min(parsed, _MAX_PAGE_SIZE)


def _instance_base(instance: str) -> str:
    raw = instance.strip().rstrip("/")
    if "://" in raw:
        parsed = urlsplit(raw)
        if parsed.scheme not in {"http", "https"} or not parsed.hostname:
            raise UserFacingError("ServiceNow instance must be an https host or a subdomain")
        port = f":{parsed.port}" if parsed.port else ""
        return f"{parsed.scheme}://{parsed.hostname}{port}"
    if not raw or any(char in raw for char in "/?#"):
        raise UserFacingError("ServiceNow instance must be an https host or a subdomain")
    host = raw if "." in raw else f"{raw}.service-now.com"
    return f"https://{host}"


def _stamp(value: object) -> str | None:
    if isinstance(value, datetime):
        return value.strftime("%Y-%m-%d %H:%M:%S")
    if isinstance(value, str) and value.strip():
        text = value.strip().replace("T", " ")
        return text[:19]
    return None


def _parse_cursor(value: object) -> datetime:
    if isinstance(value, datetime):
        return value.replace(tzinfo=None)
    if isinstance(value, str):
        text = value.strip().replace("T", " ")
        if len(text) >= 19:
            text = text[:19]
        try:
            return datetime.strptime(text, "%Y-%m-%d %H:%M:%S")
        except ValueError:
            raise UserFacingError(
                "ServiceNow returned a timestamp that is not yyyy-MM-dd HH:mm:ss"
            ) from None
    raise UserFacingError("ServiceNow returned a row without a timestamp")
