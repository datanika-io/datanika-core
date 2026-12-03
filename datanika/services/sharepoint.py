"""SharePoint source (core#1730).

One connection type. ``list`` syncs a list with Microsoft Graph delta queries.
``files`` reads csv, jsonl, parquet, and excel files from a document library.
The dlt verified-sources package is not a dependency.
"""

import csv
import io
import json
from json import JSONDecodeError
from urllib.parse import quote
from zipfile import BadZipFile

import dlt
import openpyxl
import pyarrow as pa
import pyarrow.parquet as pq
import requests
from openpyxl.utils.exceptions import InvalidFileException

from datanika.errors import UserFacingError
from datanika.services.egress_guard import build_guarded_session

_GRAPH = "https://graph.microsoft.com/v1.0"
_OAUTH_URL = "https://login.microsoftonline.com/{tenant}/oauth2/v2.0/token"
_SCOPE = "https://graph.microsoft.com/.default"
_HTTP_TIMEOUT_SECONDS = 60
_MODES = {"list", "files"}
_FILE_EXTENSIONS = {
    "csv": ".csv",
    "jsonl": ".jsonl",
    "parquet": ".parquet",
    "excel": ".xlsx",
}
_MAX_PAGES = 100


def http_call(
    method: str,
    url: str,
    *,
    headers: dict | None = None,
    form: dict | None = None,
) -> tuple[int, bytes]:
    """One Graph or token call. The client secret stays in the token form."""
    session = build_guarded_session()
    try:
        response = session.request(
            method,
            url,
            headers=headers,
            data=form,
            timeout=_HTTP_TIMEOUT_SECONDS,
        )
    except requests.RequestException:
        raise UserFacingError("SharePoint could not be reached") from None
    return response.status_code, response.content


def build_sharepoint_source(
    config: dict,
    *,
    mode: object = None,
    list_title: object = None,
    folder_path: object = None,
    file_type: object = None,
    table_name: object = None,
    library: object = None,
    sheet_name: object = None,
):
    """A dlt source for one SharePoint list or one document-library file type."""
    tenant_id = _required(config, "tenant_id")
    client_id = _required(config, "client_id")
    client_secret = _required(config, "client_secret")
    site_id = _required(config, "site_id")
    chosen_mode = _mode(mode, config)
    site = quote(site_id, safe="")

    @dlt.source(name="sharepoint")
    def _source():
        if chosen_mode == "list":
            title = _required_text(_override(list_title, config, "list_title"), "list_title")
            return _list_resource(tenant_id, client_id, client_secret, site, title)
        kind = _file_kind(_override(file_type, config, "file_type"))
        table = _table_name(_override(table_name, config, "table_name"))
        folder = _override(folder_path, config, "folder_path")
        chosen_library = _override(library, config, "library")
        chosen_sheet = _override(sheet_name, config, "sheet_name")
        return _file_resource(
            tenant_id,
            client_id,
            client_secret,
            site,
            kind,
            table,
            folder,
            chosen_library,
            chosen_sheet,
        )

    return _source()


def _list_resource(tenant_id: str, client_id: str, client_secret: str, site: str, title: str):
    start = f"{_GRAPH}/sites/{site}/lists/{quote(title, safe='')}/items/delta"

    @dlt.resource(
        name=_snake(title),
        primary_key="id",
        write_disposition="merge",
        columns={"id": {"data_type": "text", "nullable": False}},
    )
    def _list():
        state = dlt.current.resource_state()
        token = _access_token(tenant_id, client_id, client_secret)
        url = state.get("delta_link") or f"{start}?$expand=fields"
        for _page in range(_MAX_PAGES):
            body = _json(token, url)
            rows = body.get("value", [])
            if not isinstance(rows, list):
                raise UserFacingError("SharePoint list delta returned no items")
            for item in rows:
                yield _list_row(item)
            nxt = body.get("@odata.nextLink")
            if isinstance(nxt, str) and nxt:
                url = nxt
                continue
            delta = body.get("@odata.deltaLink")
            if isinstance(delta, str) and delta:
                state["delta_link"] = delta
            return
        raise UserFacingError("SharePoint list delta did not end")

    return _list


def _file_resource(
    tenant_id: str,
    client_id: str,
    client_secret: str,
    site: str,
    kind: str,
    table: str,
    folder: str,
    library: str,
    sheet_name: str,
):
    extension = _FILE_EXTENSIONS[kind]

    @dlt.resource(
        name=table,
        write_disposition="merge",
        merge_key="_dlt_file_url",
        columns={
            "id": {"data_type": "text", "nullable": True},
            "_dlt_file_url": {"data_type": "text", "nullable": False},
            "_dlt_file_name": {"data_type": "text", "nullable": True},
            "_dlt_file_modified_at": {"data_type": "text", "nullable": True},
        },
    )
    def _files():
        token = _access_token(tenant_id, client_id, client_secret)
        drive_id = _drive_id(token, site, library)
        for item in _children(token, drive_id, folder):
            name = item.get("name")
            item_id = item.get("id")
            if not isinstance(name, str) or not name.lower().endswith(extension):
                continue
            if not isinstance(item_id, str) or not item_id:
                raise UserFacingError("SharePoint file is missing id")
            quoted_id = quote(item_id, safe="")
            content = _bytes(
                token,
                f"{_GRAPH}/drives/{quote(drive_id, safe='')}/items/{quoted_id}/content",
            )
            if not content:
                continue
            file_url = _file_url(library, folder, name)
            modified = item.get("lastModifiedDateTime")
            modified_at = modified if isinstance(modified, str) else ""
            for record in _parse(content, kind, sheet_name):
                yield _stamp(record, file_url, name, modified_at)

    return _files


def _access_token(tenant_id: str, client_id: str, client_secret: str) -> str:
    status, content = http_call(
        "POST",
        _OAUTH_URL.format(tenant=quote(tenant_id, safe="")),
        form={
            "client_id": client_id,
            "client_secret": client_secret,
            "scope": _SCOPE,
            "grant_type": "client_credentials",
        },
    )
    body = _decode_json(status, content)
    token = body.get("access_token")
    if not isinstance(token, str) or not token:
        raise UserFacingError("SharePoint did not return an access token")
    return token


def _drive_id(token: str, site: str, library: str) -> str:
    if library:
        body = _json(token, f"{_GRAPH}/sites/{site}/drives")
        drives = body.get("value")
        if not isinstance(drives, list):
            raise UserFacingError("SharePoint document library was not found")
        for drive in drives:
            if not isinstance(drive, dict):
                continue
            if library in {drive.get("name"), drive.get("displayName")}:
                drive_id = drive.get("id")
                if isinstance(drive_id, str) and drive_id:
                    return drive_id
        raise UserFacingError("SharePoint document library was not found")
    body = _json(token, f"{_GRAPH}/sites/{site}/drive")
    drive_id = body.get("id")
    if not isinstance(drive_id, str) or not drive_id:
        raise UserFacingError("SharePoint site drive is missing id")
    return drive_id


def _children(token: str, drive_id: str, folder: str):
    drive = quote(drive_id, safe="")
    if folder:
        url = f"{_GRAPH}/drives/{drive}/root:/{quote(folder.strip('/'), safe='/')}:/children"
    else:
        url = f"{_GRAPH}/drives/{drive}/root/children"
    for _page in range(_MAX_PAGES):
        body = _json(token, url)
        rows = body.get("value", [])
        if not isinstance(rows, list):
            raise UserFacingError("SharePoint folder listing returned no items")
        for item in rows:
            if isinstance(item, dict) and "folder" not in item:
                yield item
        nxt = body.get("@odata.nextLink")
        if not isinstance(nxt, str) or not nxt:
            return
        url = nxt
    raise UserFacingError("SharePoint folder listing did not end")


def _json(token: str, url: str) -> dict:
    return _decode_json(*http_call("GET", url, headers=_bearer(token)))


def _bytes(token: str, url: str) -> bytes:
    status, content = http_call("GET", url, headers=_bearer(token))
    return _ok(status, content)


def _bearer(token: str) -> dict:
    return {"Authorization": f"Bearer {token}"}


def _ok(status: int, content: bytes) -> bytes:
    if status == 410:
        raise UserFacingError("SharePoint delta link expired. Run the list again to refresh it.")
    if status >= 400:
        raise UserFacingError(f"SharePoint returned {status}")
    return content


def _decode_json(status: int, content: bytes) -> dict:
    raw = _ok(status, content)
    try:
        body = json.loads(raw.decode("utf-8"))
    except (UnicodeDecodeError, JSONDecodeError):
        raise UserFacingError("SharePoint returned a response that is not JSON") from None
    if not isinstance(body, dict):
        raise UserFacingError("SharePoint returned a response that is not JSON")
    return body


def _list_row(item: object) -> dict:
    if not isinstance(item, dict):
        raise UserFacingError("SharePoint list item is not an object")
    item_id = item.get("id")
    if not isinstance(item_id, str) or not item_id:
        raise UserFacingError("SharePoint list item is missing id")
    fields = item.get("fields")
    source = fields if isinstance(fields, dict) else {}
    row = {
        key: value
        for key, value in source.items()
        if isinstance(key, str) and not key.startswith("@")
    }
    row["id"] = item_id
    return row


def _parse(content: bytes, kind: str, sheet_name: str):
    if kind == "csv":
        yield from _csv_rows(content)
    elif kind == "jsonl":
        yield from _jsonl_rows(content)
    elif kind == "parquet":
        yield from _parquet_rows(content)
    else:
        yield from _excel_rows(content, sheet_name)


def _csv_rows(content: bytes):
    text = content.decode("utf-8-sig")
    for record in csv.DictReader(io.StringIO(text)):
        if any(value not in (None, "") for value in record.values()):
            yield dict(record)


def _jsonl_rows(content: bytes):
    for line in content.decode("utf-8-sig").splitlines():
        if not line.strip():
            continue
        try:
            record = json.loads(line)
        except JSONDecodeError:
            raise UserFacingError("SharePoint jsonl row is not JSON") from None
        if not isinstance(record, dict):
            raise UserFacingError("SharePoint jsonl row is not an object")
        yield record


def _parquet_rows(content: bytes):
    try:
        table = pq.read_table(io.BytesIO(content))
    except pa.ArrowInvalid:
        raise UserFacingError("SharePoint could not read the parquet file") from None
    yield from table.to_pylist()


def _excel_rows(content: bytes, sheet_name: str):
    try:
        workbook = openpyxl.load_workbook(io.BytesIO(content), read_only=True, data_only=True)
    except (InvalidFileException, BadZipFile):
        raise UserFacingError("SharePoint could not read the excel file") from None
    try:
        if sheet_name:
            if sheet_name not in workbook.sheetnames:
                raise UserFacingError("SharePoint workbook has no sheet with that name")
            sheets = [workbook[sheet_name]]
        else:
            sheets = list(workbook.worksheets)
        for sheet in sheets:
            rows = sheet.iter_rows(values_only=True)
            try:
                header = next(rows)
            except StopIteration:
                continue
            names = ["" if cell is None else str(cell) for cell in header]
            for values in rows:
                if values is None or all(cell in (None, "") for cell in values):
                    continue
                record = {}
                for name, cell in zip(names, values, strict=False):
                    if name and not name.startswith("@"):
                        record[name] = cell
                if record:
                    yield record
    finally:
        workbook.close()


def _stamp(record: dict, file_url: str, name: str, modified: str) -> dict:
    row = dict(record)
    if "id" in row and row["id"] is not None and not isinstance(row["id"], bool):
        row["id"] = str(row["id"])
    row["_dlt_file_url"] = file_url
    row["_dlt_file_name"] = name
    row["_dlt_file_modified_at"] = modified
    return row


def _file_url(library: str, folder: str, name: str) -> str:
    root = library or "default"
    prefix = folder.strip("/")
    path = f"{prefix}/{name}" if prefix else name
    return f"sharepoint://{root}/{path}"


def _required(config: dict, key: str) -> str:
    value = config.get(key)
    if not isinstance(value, str) or not value.strip():
        raise UserFacingError(f"SharePoint source requires '{key}'")
    return value.strip()


def _override(value: object, config: dict, key: str) -> str:
    if isinstance(value, str) and value.strip():
        return value.strip()
    stored = config.get(key, "")
    if stored is None:
        return ""
    if not isinstance(stored, str):
        raise UserFacingError(f"SharePoint source requires '{key}'")
    return stored.strip()


def _required_text(value: str, key: str) -> str:
    if not value:
        raise UserFacingError(f"SharePoint source requires '{key}'")
    return value


def _mode(value: object, config: dict) -> str:
    if isinstance(value, str) and value.strip() in _MODES:
        return value.strip()
    stored = config.get("mode")
    if isinstance(stored, str) and stored.strip() in _MODES:
        return stored.strip()
    raise UserFacingError("SharePoint mode must be list or files")


def _file_kind(value: str) -> str:
    if value not in _FILE_EXTENSIONS:
        raise UserFacingError("SharePoint file_type must be csv, jsonl, parquet, or excel")
    return value


def _table_name(value: str) -> str:
    name = _snake(value)
    if not name:
        raise UserFacingError("SharePoint source requires 'table_name'")
    return name


def _snake(value: str) -> str:
    cleaned = "".join(char.lower() if char.isalnum() else "_" for char in value.strip())
    while "__" in cleaned:
        cleaned = cleaned.replace("__", "_")
    return cleaned.strip("_")
