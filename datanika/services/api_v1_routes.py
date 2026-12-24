"""REST API v1 — CRUD endpoints for connections, uploads, pipelines,
transformations, schedules, and runs.

All endpoints use @api_endpoint() for authentication + rate limiting.
Tenant isolation via api_key.org_id.
"""

import copy
import json
import logging

from starlette.requests import Request
from starlette.responses import JSONResponse
from starlette.routing import Route

from datanika.errors import UserFacingError
from datanika.models.audit_log import AuditAction
from datanika.models.catalog_entry import CatalogEntryType
from datanika.models.connection import ConnectionType
from datanika.models.dependency import NodeType
from datanika.models.notification_channel import ChannelType
from datanika.models.pipeline import DbtCommand
from datanika.models.run import (
    CANCELLABLE_RUN_STATUSES,
    NON_TERMINAL_RUN_STATUSES,
    RunStatus,
)
from datanika.models.transformation import Materialization
from datanika.services.api_middleware import api_endpoint
from datanika.services.audit_service import AuditService
from datanika.services.authorization import InsufficientRoleError, assert_org_role
from datanika.services.catalog_service import CatalogService
from datanika.services.connection_service import (
    ConnectionService,
    run_connection_test_bounded,
    validate_connection_name,
)
from datanika.services.encryption import EncryptionService
from datanika.services.execution_service import ExecutionService
from datanika.services.notification_service import NotificationService
from datanika.services.pipeline_service import PipelineService
from datanika.services.run_cancellation import cancellation_notice
from datanika.services.schedule_service import ScheduleService
from datanika.services.transformation_service import TransformationService
from datanika.services.upload_service import UploadService, validate_upload_name

logger = logging.getLogger(__name__)


def _audit(
    session,
    org_id: int,
    user_id: int | None,
    action: AuditAction | str,
    resource_type: str,
    *,
    resource_id: int | None = None,
    old_values: dict | None = None,
    new_values: dict | None = None,
    api_key_id: int,
) -> None:
    """A mutating v1 route's row, on the handler's own session (SPEC_AUDIT_TRAIL §9).

    ``AuditAction(action)`` rejects a typo before the write (§9.9). ``api_key_id`` is
    recorded and the key's name is not (§8.6): a name is free text, and redaction
    matches key names, so personal data under ``api_key_name`` would be stored whole.
    The swallow is ``BaseState._audit``'s policy. ``log_action`` still flushes, so a
    failure that breaks the session fails the caller's commit — this protects a bad
    payload, not a broken session.
    """
    published = {} if new_values is None else dict(new_values)
    published["api_key_id"] = api_key_id
    try:
        AuditService().log_action(
            session,
            org_id,
            user_id,
            AuditAction(action),
            resource_type,
            resource_id=resource_id,
            old_values=old_values,
            new_values=published,
        )
    except Exception:
        logger.exception(
            "Audit write failed and was dropped: action=%s resource=%s org=%s key=%s",
            action,
            resource_type,
            org_id,
            api_key_id,
        )


def _record_import(session, api_key, created: dict[str, list]) -> None:
    """One row for the import, counting all four sections (SPEC_AUDIT_TRAIL §9.8)."""
    counts = {
        "connections_imported": len(created["connections"]),
        "uploads_imported": len(created["uploads"]),
        "pipelines_imported": len(created["pipelines"]),
        "transformations_imported": len(created["transformations"]),
    }
    if not any(counts.values()):
        return
    _audit(
        session,
        api_key.org_id,
        api_key.user_id,
        AuditAction.CREATE,
        "import",
        new_values=counts,
        api_key_id=api_key.id,
    )


_pipeline_svc = PipelineService()
_transform_svc = TransformationService()
_exec_svc = ExecutionService()
_notif_svc = NotificationService()

# Lazy-init services that depend on encryption key (not valid at import time in tests)
_conn_svc = None
_upload_svc = None
_schedule_svc = None


def _get_conn_svc():
    global _conn_svc
    if _conn_svc is None:
        from datanika.config import settings as _s

        _conn_svc = ConnectionService(EncryptionService(_s.credential_encryption_key))
    return _conn_svc


def _get_upload_svc():
    global _upload_svc
    if _upload_svc is None:
        _upload_svc = UploadService(_get_conn_svc())
    return _upload_svc


def _get_schedule_svc():
    global _schedule_svc
    if _schedule_svc is None:
        _schedule_svc = ScheduleService(
            _get_upload_svc(), _transform_svc, pipeline_service=_pipeline_svc
        )
    return _schedule_svc


def _json_cell(value):
    """Convert a query/preview cell to a value stdlib json can encode.

    Starlette ``JSONResponse`` uses ``json.dumps``. A warehouse ``Decimal``
    raises ``TypeError`` there. Stringify so ``Decimal('90.00')`` stays
    ``90.00`` on the wire; a float conversion would print the binary miss.
    Lists and dicts stay JSON arrays and objects; nested Decimals inside
    them are converted the same way.
    """
    if value is None or isinstance(value, (str, int, float, bool)):
        return value
    if isinstance(value, dict):
        return {str(key): _json_cell(item) for key, item in value.items()}
    if isinstance(value, (list, tuple)):
        return [_json_cell(item) for item in value]
    return str(value)


def _json_rows(rows):
    return [[_json_cell(value) for value in row] for row in rows]


def _error(status: int, message: str) -> JSONResponse:
    return JSONResponse({"error": {"code": status, "message": message}}, status_code=status)


def _typed_error(status: int, code: str, message: str, **extra) -> JSONResponse:
    """Return an error response where `code` is a machine-readable string.

    Used by Tier 2 agent endpoints (compile / preview) so AI agents can
    branch on the error class without string-matching the message.
    """
    body = {"error": {"code": code, "message": message, **extra}}
    return JSONResponse(body, status_code=status)


async def _body(request: Request) -> dict:
    raw = await request.body()
    if not raw:
        return {}
    try:
        return json.loads(raw)
    except json.JSONDecodeError:
        return {}


def _body_sync(request: Request) -> dict:
    """Sync equivalent of ``_body`` for sync (``def``) handlers under E12.

    Relies on ``api_middleware`` pre-consuming the body before dispatch
    (``await request.body()`` on POST/PUT/PATCH), so the bytes are already
    cached on ``request._body``. Reading the cached attribute is a pure
    attribute access — no loop needed.
    """
    raw = getattr(request, "_body", b"") or b""
    if not raw:
        return {}
    try:
        return json.loads(raw)
    except json.JSONDecodeError:
        return {}


def _raw_body_sync(request: Request) -> bytes:
    """Sync raw-body reader for handlers that parse non-JSON payloads (YAML)."""
    return getattr(request, "_body", b"") or b""


# ---------------------------------------------------------------------------
# Serializers
# ---------------------------------------------------------------------------


def _ser_connection(c):
    return {
        "id": c.id,
        "name": c.name,
        "connection_type": c.connection_type.value,
        "direction": c.direction.value,
        "created_at": c.created_at.isoformat() if c.created_at else None,
        "updated_at": c.updated_at.isoformat() if c.updated_at else None,
    }


def _ser_upload(u):
    return {
        "id": u.id,
        "name": u.name,
        "description": u.description,
        "source_connection_id": u.source_connection_id,
        "destination_connection_id": u.destination_connection_id,
        "dlt_config": u.dlt_config,
        "status": u.status.value,
        "created_at": u.created_at.isoformat() if u.created_at else None,
        "updated_at": u.updated_at.isoformat() if u.updated_at else None,
    }


def _ser_pipeline(p):
    return {
        "id": p.id,
        "name": p.name,
        "description": p.description,
        "destination_connection_id": p.destination_connection_id,
        "command": p.command.value,
        "full_refresh": p.full_refresh,
        "models": p.models,
        "custom_selector": p.custom_selector,
        "status": p.status.value,
        "created_at": p.created_at.isoformat() if p.created_at else None,
        "updated_at": p.updated_at.isoformat() if p.updated_at else None,
    }


def _ser_transformation(t):
    return {
        "id": t.id,
        "name": t.name,
        "description": t.description,
        "sql_body": t.sql_body,
        "materialization": t.materialization.value,
        "schema_name": t.schema_name,
        "tests_config": t.tests_config,
        "destination_connection_id": t.destination_connection_id,
        "tags": t.tags,
        "created_at": t.created_at.isoformat() if t.created_at else None,
        "updated_at": t.updated_at.isoformat() if t.updated_at else None,
    }


def _ser_schedule(s):
    return {
        "id": s.id,
        "target_type": s.target_type.value,
        "target_id": s.target_id,
        "cron_expression": s.cron_expression,
        "timezone": s.timezone,
        "is_active": s.is_active,
        "created_at": s.created_at.isoformat() if s.created_at else None,
        "updated_at": s.updated_at.isoformat() if s.updated_at else None,
    }


def _ser_run(r):
    from datanika.services.dependency_check import public_waiting

    waiting_for, waiting_until = public_waiting(r)
    return {
        "id": r.id,
        "target_type": r.target_type.value,
        "target_id": r.target_id,
        "status": r.status.value,
        "started_at": r.started_at.isoformat() if r.started_at else None,
        "finished_at": r.finished_at.isoformat() if r.finished_at else None,
        "rows_loaded": r.rows_loaded,
        "error_message": r.error_message,
        "created_at": r.created_at.isoformat() if r.created_at else None,
        "waiting_for": waiting_for,
        "waiting_until": waiting_until.isoformat() if waiting_until else None,
    }


#: What a member below the channel threshold reads in place of each configuration value.
REDACTED = "[redacted]"


def _ser_channel(ch, *, reveal_config: bool = True):
    """``reveal_config=False`` keeps the configuration's KEYS and replaces every value.

    SPEC_SERVICE_AUTHORIZATION §2 puts notification channels at ``admin`` because the row holds
    the webhook URL / bot token, and ``NotificationService._redact`` treats every config value as
    a secret; the Reflex list renders no configuration for any role.
    """
    config = ch.config if reveal_config else dict.fromkeys(ch.config or {}, REDACTED)
    return {
        "id": ch.id,
        "name": ch.name,
        "channel_type": ch.channel_type.value,
        "config": config,
        "events": ch.events,
        "is_active": ch.is_active,
        "created_at": ch.created_at.isoformat() if ch.created_at else None,
        "updated_at": ch.updated_at.isoformat() if ch.updated_at else None,
    }


def _ser_catalog_entry(e):
    return {
        "id": e.id,
        "entry_type": e.entry_type.value,
        "origin_type": e.origin_type.value,
        "origin_id": e.origin_id,
        "schema_name": e.schema_name,
        "table_name": e.table_name,
        "dataset_name": e.dataset_name,
        "connection_id": e.connection_id,
        "description": e.description,
        "columns": e.columns or [],
        "dbt_config": e.dbt_config or {},
        "created_at": e.created_at.isoformat() if e.created_at else None,
        "updated_at": e.updated_at.isoformat() if e.updated_at else None,
    }


# ---------------------------------------------------------------------------
# Connections
# ---------------------------------------------------------------------------


@api_endpoint(required_scope="connections:read")
def list_connections(request, api_key, session):
    items = _get_conn_svc().list_connections(session, api_key.org_id)
    return JSONResponse({"items": [_ser_connection(c) for c in items]})


@api_endpoint(required_scope="connections:read")
def get_connection(request, api_key, session):
    conn_id = int(request.path_params["id"])
    conn = _get_conn_svc().get_connection(session, api_key.org_id, conn_id)
    if conn is None:
        return _error(404, "Connection not found")
    return JSONResponse(_ser_connection(conn))


@api_endpoint(required_scope="connections:write")
def create_connection(request, api_key, session):
    data = _body_sync(request)
    name = data.get("name")
    ct = data.get("connection_type")
    config = data.get("config")
    if not name or not ct or not isinstance(config, dict):
        return _error(400, "name, connection_type, and config (object) are required")
    try:
        connection_type = ConnectionType(ct)
    except ValueError:
        return _error(400, f"Invalid connection_type: {ct}")
    try:
        conn = _get_conn_svc().create_connection(
            session,
            api_key.org_id,
            name,
            connection_type,
            config,
            actor_user_id=api_key.user_id,
        )
    except InsufficientRoleError:
        # 🚨 Must NOT be swallowed here. `InsufficientRoleError` is a `UserFacingError`,
        # which is a `ValueError`, so the broad handler below would turn a permissions
        # refusal into a 400 with a prose message -- and `api_middleware`'s §7.1 handler,
        # which produces the 403 carrying `required_role`, would never see it. That is
        # core#896's shape again: a gate that cannot fire because something upstream
        # already answered.
        raise
    # core#1569 AC3. Was `except (ValueError, Exception)`, which rendered `str(exc)` of ANY
    # exception to the caller -- so a KeyError in a service became a 400 carrying text nobody
    # wrote for a user. `UserFacingError` is the marker that exists for exactly this decision
    # (`datanika/errors.py`); anything outside it now reaches `api_middleware` and stays a 500.
    except UserFacingError as exc:
        return _error(400, str(exc))
    _audit(
        session,
        api_key.org_id,
        api_key.user_id,
        AuditAction.CREATE,
        "connection",
        resource_id=conn.id,
        new_values={"name": conn.name, "connection_type": conn.connection_type.value},
        api_key_id=api_key.id,
    )
    return JSONResponse(_ser_connection(conn), status_code=201)


@api_endpoint(required_scope="connections:read")
def parse_openapi(request, api_key, session):
    """Parse an OpenAPI 3.x spec into a preview of the derived connector —
    base_url, auth schemes, and readable resources with columns.

    Takes the document inline (``spec_inline``) or fetches it from
    ``spec_url`` (P2, core#410) behind the SPEC §7 guards: https only, public
    host, every redirect hop re-checked, 10s timeout, 5 MB streamed cap.

    Stateless: creates no connection, so an agent/UI can preview before
    committing. See SPEC_OPENAPI_CONNECTOR.md (#325, #410).
    """
    from datanika.services.openapi_fetch import resolve_spec
    from datanika.services.openapi_import import OpenApiImportError, parse_openapi_spec

    data = _body_sync(request)
    try:
        spec = resolve_spec(data.get("spec_inline"), data.get("spec_url"))
        parsed = parse_openapi_spec(spec, base_url_override=data.get("base_url"))
    except OpenApiImportError as exc:
        return JSONResponse({"error": str(exc), "code": exc.code}, status_code=400)
    return JSONResponse(
        {
            "base_url": parsed.base_url,
            "auth_schemes": parsed.auth_schemes,
            "resources": [
                {
                    "name": r["name"],
                    "path": r["endpoint"]["path"],
                    "method": r["endpoint"]["method"],
                    "data_selector": r["endpoint"].get("data_selector"),
                    "primary_key": r.get("primary_key"),
                    "columns": r["columns"],
                    "summary": (r.get("_source") or {}).get("summary"),
                }
                for r in parsed.resources
            ],
            "warnings": parsed.warnings,
        }
    )


@api_endpoint(required_scope="connections:write")
def update_connection(request, api_key, session):
    conn_id = int(request.path_params["id"])
    data = _body_sync(request)
    existing = _get_conn_svc().get_connection(session, api_key.org_id, conn_id)
    was_name = existing.name if existing is not None else None
    was_type = existing.connection_type.value if existing is not None else None
    was_config = None
    if existing is not None and "config" in data:
        current = _get_conn_svc().get_connection_config(session, api_key.org_id, conn_id)
        was_config = copy.deepcopy(current) if current is not None else None
    kwargs = {}
    if "name" in data:
        kwargs["name"] = data["name"]
    if "connection_type" in data:
        try:
            kwargs["connection_type"] = ConnectionType(data["connection_type"])
        except ValueError:
            return _error(400, f"Invalid connection_type: {data['connection_type']}")
    if "config" in data:
        kwargs["config"] = data["config"]
    try:
        conn = _get_conn_svc().update_connection(
            session, api_key.org_id, conn_id, actor_user_id=api_key.user_id, **kwargs
        )
    except InsufficientRoleError:
        raise  # §7.1 belongs to api_middleware -- see create_connection above
    except ValueError as exc:
        return _error(400, str(exc))
    if conn is None:
        return _error(404, "Connection not found")
    # §9.6. `was_*` is taken before the call. `conn` is the same object the
    # service mutates, so reading it afterwards is the new value. Config is
    # compared and never stored: it holds the credential.
    config_changed = False
    if was_config is not None:
        now_config = _get_conn_svc().get_connection_config(session, api_key.org_id, conn_id)
        config_changed = now_config != was_config
    if existing is not None and (
        conn.name != was_name or conn.connection_type.value != was_type or config_changed
    ):
        _audit(
            session,
            api_key.org_id,
            api_key.user_id,
            AuditAction.UPDATE,
            "connection",
            resource_id=conn.id,
            old_values={"name": was_name, "connection_type": was_type},
            new_values={"name": conn.name, "connection_type": conn.connection_type.value},
            api_key_id=api_key.id,
        )
    return JSONResponse(_ser_connection(conn))


@api_endpoint(required_scope="connections:write")
def delete_connection(request, api_key, session):
    conn_id = int(request.path_params["id"])
    conn = _get_conn_svc().get_connection(session, api_key.org_id, conn_id)
    was = (
        {"name": conn.name, "connection_type": conn.connection_type.value}
        if conn is not None
        else None
    )
    if not _get_conn_svc().delete_connection(
        session, api_key.org_id, conn_id, actor_user_id=api_key.user_id
    ):
        return _error(404, "Connection not found")
    _audit(
        session,
        api_key.org_id,
        api_key.user_id,
        AuditAction.DELETE,
        "connection",
        resource_id=conn_id,
        old_values=was,
        api_key_id=api_key.id,
    )
    return JSONResponse({"deleted": True})


@api_endpoint(required_scope="connections:write")
def test_connection(request, api_key, session):
    conn_id = int(request.path_params["id"])
    config = _get_conn_svc().get_connection_config(session, api_key.org_id, conn_id)
    if config is None:
        return _error(404, "Connection not found")
    conn = _get_conn_svc().get_connection(session, api_key.org_id, conn_id)
    # SPEC_SERVICE_AUTHORIZATION §11 (core#1370): Test requires `editor` on BOTH surfaces, and the
    # two must agree or a later scope edit splits them silently.
    #
    # §7.3's ordering is load-bearing: AFTER the org-scoped lookup, so a cross-org probe still
    # answers 404 and the refusal never confirms the row exists somewhere; BEFORE the outbound
    # connection, which is the thing being authorised.
    #
    # ⚠️ §11.3 predicted this needed no new code, reasoning that `connections:write` plus core#681's
    # intersection already implies `editor`. Measured otherwise: the intersection happens inside
    # `assert_org_role`, which *services* call, and this endpoint calls only `get_connection_config`
    # and `get_connection` — both unguarded reads — plus a pure verdict function. So the key's
    # scope was checked and its owner's current role never was.
    assert_org_role(
        session,
        api_key.org_id,
        api_key.user_id,
        required="editor",
        operation="test_connection",
    )
    # core#1367. This handler is synchronous, so `api_middleware` runs it in the process's default
    # executor — the pool every synchronous handler shares — and it holds this request's database
    # session for as long as it waits. A driver handed a host that accepts TCP and then says nothing
    # does not always return, and nothing here bounded that wait. The test now runs on the dedicated
    # connection-test pool, and this call answers within the budget.
    verdict = run_connection_test_bounded(config, conn.connection_type)
    ok, msg = verdict.ok, verdict.message
    # core#821: the service verdict is now True / False / **None** ("not
    # tested"). `success` must stay strictly boolean -- letting None through
    # would turn a documented bool into a nullable one, which
    # `docs/api_versioning.md` classes as a breaking type change. A test that
    # did not run did not succeed, so None maps to False, and the distinction
    # a caller actually needs arrives as a NEW field (explicitly non-breaking).
    return JSONResponse({"success": ok is True, "tested": ok is not None, "message": msg})


def _load_conn_and_config(session, api_key, conn_id):
    """Helper: load connection + decrypted config, or return error tuple."""
    config = _get_conn_svc().get_connection_config(session, api_key.org_id, conn_id)
    if config is None:
        return None, None, _error(404, "Connection not found")
    conn = _get_conn_svc().get_connection(session, api_key.org_id, conn_id)
    return conn, config, None


@api_endpoint(required_scope="connections:read")
def introspect_connection(request, api_key, session):
    """List schemas/tables (and optionally columns) of a source connection."""
    conn_id = int(request.path_params["id"])
    conn, config, err = _load_conn_and_config(session, api_key, conn_id)
    if err is not None:
        return err
    data = _body_sync(request)
    schema = data.get("schema")
    try:
        tables = ConnectionService.list_tables(config, conn.connection_type, schema=schema)
    except ValueError as exc:
        return _error(400, str(exc))
    except Exception as exc:
        logger.exception("Introspection failed for connection %s", conn_id)
        return _error(500, f"Introspection failed: {exc}")
    return JSONResponse({"tables": tables})


@api_endpoint(required_scope="connections:read")
def list_connection_columns(request, api_key, session):
    """List columns of a single table."""
    conn_id = int(request.path_params["id"])
    conn, config, err = _load_conn_and_config(session, api_key, conn_id)
    if err is not None:
        return err
    data = _body_sync(request)
    table = data.get("table")
    if not table:
        return _error(400, "table is required")
    schema = data.get("schema")
    try:
        columns = ConnectionService.list_columns(
            config, conn.connection_type, table=table, schema=schema
        )
    except ValueError as exc:
        return _error(400, str(exc))
    except Exception as exc:
        logger.exception("Column listing failed for connection %s", conn_id)
        return _error(500, f"Column listing failed: {exc}")
    return JSONResponse({"columns": columns})


@api_endpoint(required_scope="connections:read")
def preview_connection(request, api_key, session):
    """Return the first N rows of a table."""
    conn_id = int(request.path_params["id"])
    conn, config, err = _load_conn_and_config(session, api_key, conn_id)
    if err is not None:
        return err
    data = _body_sync(request)
    table = data.get("table")
    if not table:
        return _error(400, "table is required")
    schema = data.get("schema")
    limit = data.get("limit", 100)
    try:
        cols, rows = ConnectionService.preview_table(
            config, conn.connection_type, table=table, schema=schema, limit=limit
        )
    except ValueError as exc:
        return _error(400, str(exc))
    except Exception as exc:
        logger.exception("Preview failed for connection %s", conn_id)
        return _error(500, f"Preview failed: {exc}")
    return JSONResponse({"columns": cols, "rows": _json_rows(rows)})


@api_endpoint(required_scope="connections:read")
def query_connection(request, api_key, session):
    """Execute a read-only SQL query against a SQL source connection."""
    conn_id = int(request.path_params["id"])
    conn, config, err = _load_conn_and_config(session, api_key, conn_id)
    if err is not None:
        return err
    data = _body_sync(request)
    query = data.get("query")
    if not query:
        return _error(400, "query is required")
    if not ConnectionService.is_select_only(query):
        return _error(400, "Only single SELECT statements are allowed")
    try:
        cols, rows = ConnectionService.execute_query(config, conn.connection_type, query)
    except ValueError as exc:
        return _error(400, str(exc))
    except Exception as exc:
        logger.exception("Query failed for connection %s", conn_id)
        return _error(500, f"Query failed: {exc}")
    return JSONResponse({"columns": cols, "rows": _json_rows(rows)})


# ---------------------------------------------------------------------------
# Uploads
# ---------------------------------------------------------------------------


@api_endpoint(required_scope="uploads:read")
def list_uploads(request, api_key, session):
    items = _get_upload_svc().list_uploads(session, api_key.org_id)
    return JSONResponse({"items": [_ser_upload(u) for u in items]})


@api_endpoint(required_scope="uploads:read")
def get_upload(request, api_key, session):
    upload_id = int(request.path_params["id"])
    upload = _get_upload_svc().get_upload(session, api_key.org_id, upload_id)
    if upload is None:
        return _error(404, "Upload not found")
    return JSONResponse(_ser_upload(upload))


@api_endpoint(required_scope="uploads:write")
def create_upload(request, api_key, session):
    data = _body_sync(request)
    required = ("name", "source_connection_id", "destination_connection_id")
    if not all(data.get(k) for k in required):
        return _error(400, f"{', '.join(required)} are required")
    try:
        upload = _get_upload_svc().create_upload(
            session,
            api_key.org_id,
            name=data["name"],
            description=data.get("description"),
            source_connection_id=int(data["source_connection_id"]),
            destination_connection_id=int(data["destination_connection_id"]),
            dlt_config=data.get("dlt_config", {}),
            actor_user_id=api_key.user_id,
        )
    except InsufficientRoleError:
        # §7.1 belongs to api_middleware. `InsufficientRoleError` is a `UserFacingError`,
        # which is a `ValueError`, so the handler below would turn a permissions refusal
        # into a 400 and the 403 carrying `required_role` would never be produced.
        # Found by AC6 driving the endpoint, not by reading excepts (ENGINEERING_RULES §57).
        raise
    # core#1569 AC3. Was `except (ValueError, Exception)`, which rendered `str(exc)` of ANY
    # exception to the caller -- so a KeyError in a service became a 400 carrying text nobody
    # wrote for a user. `UserFacingError` is the marker that exists for exactly this decision
    # (`datanika/errors.py`); anything outside it now reaches `api_middleware` and stays a 500.
    except UserFacingError as exc:
        return _error(400, str(exc))
    _audit(
        session,
        api_key.org_id,
        api_key.user_id,
        AuditAction.CREATE,
        "upload",
        resource_id=upload.id,
        new_values={
            "name": upload.name,
            "source": str(upload.source_connection_id),
            "destination": str(upload.destination_connection_id),
        },
        api_key_id=api_key.id,
    )
    return JSONResponse(_ser_upload(upload), status_code=201)


@api_endpoint(required_scope="uploads:write")
def update_upload(request, api_key, session):
    upload_id = int(request.path_params["id"])
    data = _body_sync(request)
    existing = _get_upload_svc().get_upload(session, api_key.org_id, upload_id)
    was_name = existing.name if existing is not None else None
    was_source = str(existing.source_connection_id) if existing is not None else None
    was_dest = str(existing.destination_connection_id) if existing is not None else None
    was_desc = existing.description if existing is not None else None
    was_dlt = copy.deepcopy(existing.dlt_config) if existing is not None else None
    kwargs = {}
    for key in ("name", "description", "dlt_config"):
        if key in data:
            kwargs[key] = data[key]
    try:
        upload = _get_upload_svc().update_upload(
            session, api_key.org_id, upload_id, **kwargs, actor_user_id=api_key.user_id
        )
    except InsufficientRoleError:
        # §7.1 belongs to api_middleware. `InsufficientRoleError` is a `UserFacingError`,
        # which is a `ValueError`, so the handler below would turn a permissions refusal
        # into a 400 and the 403 carrying `required_role` would never be produced.
        # Found by AC6 driving the endpoint, not by reading excepts (ENGINEERING_RULES §57).
        raise
    except ValueError as exc:
        return _error(400, str(exc))
    if upload is None:
        return _error(404, "Upload not found")
    # §9.6. Description and dlt_config decide whether a row is owed. The row
    # carries the twin's keys (upload_state.py). dlt_config stays out of it.
    if existing is not None and (
        upload.name != was_name or upload.description != was_desc or upload.dlt_config != was_dlt
    ):
        _audit(
            session,
            api_key.org_id,
            api_key.user_id,
            AuditAction.UPDATE,
            "upload",
            resource_id=upload.id,
            old_values={"name": was_name, "source": was_source, "destination": was_dest},
            new_values={
                "name": upload.name,
                "source": str(upload.source_connection_id),
                "destination": str(upload.destination_connection_id),
            },
            api_key_id=api_key.id,
        )
    return JSONResponse(_ser_upload(upload))


@api_endpoint(required_scope="uploads:write")
def delete_upload(request, api_key, session):
    upload_id = int(request.path_params["id"])
    upload = _get_upload_svc().get_upload(session, api_key.org_id, upload_id)
    was = {"name": upload.name} if upload is not None else None
    if not _get_upload_svc().delete_upload(
        session, api_key.org_id, upload_id, actor_user_id=api_key.user_id
    ):
        return _error(404, "Upload not found")
    _audit(
        session,
        api_key.org_id,
        api_key.user_id,
        AuditAction.DELETE,
        "upload",
        resource_id=upload_id,
        old_values=was,
        api_key_id=api_key.id,
    )
    return JSONResponse({"deleted": True})


async def _trigger_and_maybe_wait(request, api_key, run):
    """Shared helper: fire-and-forget (202) or wait for the outcome (200/408/422).

    If ``?wait=true`` is set, polls the run until it reaches a terminal
    status or the timeout expires. Default timeout 120s, max 300s.

    **The status line carries the run's outcome, not just the transport's**
    (#663). ``?wait=true`` is the caller explicitly asking to block until the
    result is known, and every CI system in common use keys off ``curl``'s exit
    status — a step that reports success on a failed load turns a loud failure
    into a silent one.

    ===========================  ======
    outcome                      status
    ===========================  ======
    success                      200
    still running at timeout     408
    terminal, not success        422
    ===========================  ======

    422 rather than 5xx because the failure is in the caller's pipeline — their
    credentials, their SQL, their source — not in our server; a 5xx would page us
    for their typo. The serialised run is the body in every case, so ``status``
    and ``error_message`` stay the source of truth.

    ⚠️ **The branch tests for "not success", never for ``failed`` by name.**
    ``RunStatus`` already has ``cancelled``, and a terminal status added later
    must not silently rejoin the 200 branch.

    ⚠️ 408 and 422 here are **results**, so any client of these three endpoints
    has to treat them as such rather than as transport errors. Ours does —
    ``datanika_mcp.client.DatanikaClient._post``, via ``result_statuses``.
    """
    wait = request.query_params.get("wait", "").lower() in ("true", "1")
    if not wait:
        return JSONResponse({"run_id": run.id, "status": "pending"}, status_code=202)

    from datanika.services.run_waiter import DEFAULT_TIMEOUT, wait_for_run

    timeout_str = request.query_params.get("timeout", str(DEFAULT_TIMEOUT))
    try:
        timeout = int(timeout_str)
    except (TypeError, ValueError):
        timeout = DEFAULT_TIMEOUT

    final_run = await wait_for_run(run.id, api_key.org_id, timeout=timeout)
    if final_run is None:
        return _error(404, "Run not found after dispatch")

    result = _ser_run(final_run)
    # §4 consumer #2, and the dangerous one. This tested two string literals to mean *still
    # going*, so a non-terminal status added later fell through to the branch below and
    # returned `422 terminal-not-success` for a run that was still working.
    if final_run.status in NON_TERMINAL_RUN_STATUSES:
        result["timed_out"] = True
        return JSONResponse(result, status_code=408)
    if final_run.status.value != RunStatus.SUCCESS.value:
        return JSONResponse(result, status_code=422)
    return JSONResponse(result)


@api_endpoint(required_scope="uploads:write")
async def trigger_upload(request, api_key, session):
    upload_id = int(request.path_params["id"])
    upload = _get_upload_svc().get_upload(session, api_key.org_id, upload_id)
    if upload is None:
        return _error(404, "Upload not found")
    run = _exec_svc.create_requested_run(
        session, api_key.org_id, NodeType.UPLOAD, upload_id, actor_user_id=api_key.user_id
    )
    _audit(
        session,
        api_key.org_id,
        api_key.user_id,
        AuditAction.RUN,
        "upload",
        resource_id=upload_id,
        new_values={"target_type": "upload", "target_id": upload_id},
        api_key_id=api_key.id,
    )
    session.commit()
    from datanika.tasks.upload_tasks import run_upload_task

    run_upload_task.delay(run_id=run.id, org_id=api_key.org_id)
    return await _trigger_and_maybe_wait(request, api_key, run)


# ---------------------------------------------------------------------------
# Pipelines
# ---------------------------------------------------------------------------


@api_endpoint(required_scope="pipelines:read")
def list_pipelines(request, api_key, session):
    items = _pipeline_svc.list_pipelines(session, api_key.org_id)
    return JSONResponse({"items": [_ser_pipeline(p) for p in items]})


@api_endpoint(required_scope="pipelines:read")
def get_pipeline(request, api_key, session):
    pipeline_id = int(request.path_params["id"])
    pipeline = _pipeline_svc.get_pipeline(session, api_key.org_id, pipeline_id)
    if pipeline is None:
        return _error(404, "Pipeline not found")
    return JSONResponse(_ser_pipeline(pipeline))


@api_endpoint(required_scope="pipelines:write")
def create_pipeline(request, api_key, session):
    data = _body_sync(request)
    if not data.get("name") or not data.get("destination_connection_id"):
        return _error(400, "name and destination_connection_id are required")
    command = DbtCommand.RUN
    if "command" in data:
        try:
            command = DbtCommand(data["command"])
        except ValueError:
            return _error(400, f"Invalid command: {data['command']}")
    try:
        pipeline = _pipeline_svc.create_pipeline(
            session,
            api_key.org_id,
            name=data["name"],
            description=data.get("description"),
            destination_connection_id=int(data["destination_connection_id"]),
            command=command,
            full_refresh=data.get("full_refresh", False),
            models=data.get("models"),
            custom_selector=data.get("custom_selector"),
            actor_user_id=api_key.user_id,
        )
    except InsufficientRoleError:
        # §7.1 belongs to api_middleware. `InsufficientRoleError` is a `UserFacingError`,
        # which is a `ValueError`, so the handler below would turn a permissions refusal
        # into a 400 and the 403 carrying `required_role` would never be produced.
        # Found by AC6 driving the endpoint, not by reading excepts (ENGINEERING_RULES §57).
        raise
    # core#1569 AC3. Was `except (ValueError, Exception)`, which rendered `str(exc)` of ANY
    # exception to the caller -- so a KeyError in a service became a 400 carrying text nobody
    # wrote for a user. `UserFacingError` is the marker that exists for exactly this decision
    # (`datanika/errors.py`); anything outside it now reaches `api_middleware` and stays a 500.
    except UserFacingError as exc:
        return _error(400, str(exc))
    _audit(
        session,
        api_key.org_id,
        api_key.user_id,
        AuditAction.CREATE,
        "pipeline",
        resource_id=pipeline.id,
        new_values={"name": pipeline.name, "command": pipeline.command.value},
        api_key_id=api_key.id,
    )
    return JSONResponse(_ser_pipeline(pipeline), status_code=201)


@api_endpoint(required_scope="pipelines:write")
def update_pipeline(request, api_key, session):
    pipeline_id = int(request.path_params["id"])
    data = _body_sync(request)
    existing = _pipeline_svc.get_pipeline(session, api_key.org_id, pipeline_id)
    was_name = existing.name if existing is not None else None
    was_command = existing.command.value if existing is not None else None
    was_desc = existing.description if existing is not None else None
    was_full = existing.full_refresh if existing is not None else None
    was_models = copy.deepcopy(existing.models) if existing is not None else None
    was_selector = existing.custom_selector if existing is not None else None
    was_dest = existing.destination_connection_id if existing is not None else None
    kwargs = {}
    for key in ("name", "description", "full_refresh", "models", "custom_selector"):
        if key in data:
            kwargs[key] = data[key]
    if "destination_connection_id" in data:
        kwargs["destination_connection_id"] = int(data["destination_connection_id"])
    if "command" in data:
        try:
            kwargs["command"] = DbtCommand(data["command"])
        except ValueError:
            return _error(400, f"Invalid command: {data['command']}")
    try:
        pipeline = _pipeline_svc.update_pipeline(
            session, api_key.org_id, pipeline_id, **kwargs, actor_user_id=api_key.user_id
        )
    except InsufficientRoleError:
        # §7.1 belongs to api_middleware. `InsufficientRoleError` is a `UserFacingError`,
        # which is a `ValueError`, so the handler below would turn a permissions refusal
        # into a 400 and the 403 carrying `required_role` would never be produced.
        # Found by AC6 driving the endpoint, not by reading excepts (ENGINEERING_RULES §57).
        raise
    except ValueError as exc:
        return _error(400, str(exc))
    if pipeline is None:
        return _error(404, "Pipeline not found")
    # §9.6. The row carries the twin's keys (pipeline_state.py). Models and
    # the selector are compared so a change to them is not a silent 200.
    if existing is not None and (
        pipeline.name != was_name
        or pipeline.command.value != was_command
        or pipeline.description != was_desc
        or pipeline.full_refresh != was_full
        or pipeline.models != was_models
        or pipeline.custom_selector != was_selector
        or pipeline.destination_connection_id != was_dest
    ):
        _audit(
            session,
            api_key.org_id,
            api_key.user_id,
            AuditAction.UPDATE,
            "pipeline",
            resource_id=pipeline.id,
            old_values={"name": was_name, "command": was_command},
            new_values={"name": pipeline.name, "command": pipeline.command.value},
            api_key_id=api_key.id,
        )
    return JSONResponse(_ser_pipeline(pipeline))


@api_endpoint(required_scope="pipelines:write")
def delete_pipeline(request, api_key, session):
    pipeline_id = int(request.path_params["id"])
    pipeline = _pipeline_svc.get_pipeline(session, api_key.org_id, pipeline_id)
    was = (
        {"name": pipeline.name, "command": pipeline.command.value} if pipeline is not None else None
    )
    if not _pipeline_svc.delete_pipeline(
        session, api_key.org_id, pipeline_id, actor_user_id=api_key.user_id
    ):
        return _error(404, "Pipeline not found")
    _audit(
        session,
        api_key.org_id,
        api_key.user_id,
        AuditAction.DELETE,
        "pipeline",
        resource_id=pipeline_id,
        old_values=was,
        api_key_id=api_key.id,
    )
    return JSONResponse({"deleted": True})


@api_endpoint(required_scope="pipelines:write")
async def trigger_pipeline(request, api_key, session):
    pipeline_id = int(request.path_params["id"])
    pipeline = _pipeline_svc.get_pipeline(session, api_key.org_id, pipeline_id)
    if pipeline is None:
        return _error(404, "Pipeline not found")
    run = _exec_svc.create_requested_run(
        session, api_key.org_id, NodeType.PIPELINE, pipeline_id, actor_user_id=api_key.user_id
    )
    # §2.1. The row joins the run's commit. After it, the middleware's commit
    # is a second transaction and the dispatch has already left.
    _audit(
        session,
        api_key.org_id,
        api_key.user_id,
        AuditAction.RUN,
        "pipeline",
        resource_id=pipeline_id,
        new_values={"target_type": "pipeline", "target_id": pipeline_id},
        api_key_id=api_key.id,
    )
    session.commit()
    from datanika.tasks.pipeline_tasks import run_pipeline_task

    run_pipeline_task.delay(run_id=run.id, org_id=api_key.org_id)
    return await _trigger_and_maybe_wait(request, api_key, run)


# ---------------------------------------------------------------------------
# Transformations
# ---------------------------------------------------------------------------


@api_endpoint(required_scope="transformations:read")
def list_transformations(request, api_key, session):
    items = _transform_svc.list_transformations(session, api_key.org_id)
    return JSONResponse({"items": [_ser_transformation(t) for t in items]})


@api_endpoint(required_scope="transformations:read")
def get_transformation(request, api_key, session):
    tid = int(request.path_params["id"])
    t = _transform_svc.get_transformation(session, api_key.org_id, tid)
    if t is None:
        return _error(404, "Transformation not found")
    return JSONResponse(_ser_transformation(t))


@api_endpoint(required_scope="transformations:write")
def create_transformation(request, api_key, session):
    data = _body_sync(request)
    if not data.get("name") or not data.get("sql_body"):
        return _error(400, "name and sql_body are required")
    mat = Materialization.VIEW
    if "materialization" in data:
        try:
            mat = Materialization(data["materialization"])
        except ValueError:
            return _error(400, f"Invalid materialization: {data['materialization']}")
    try:
        t = _transform_svc.create_transformation(
            session,
            api_key.org_id,
            name=data["name"],
            sql_body=data["sql_body"],
            materialization=mat,
            description=data.get("description"),
            schema_name=data.get("schema_name", "staging"),
            tests_config=data.get("tests_config"),
            destination_connection_id=(
                int(data["destination_connection_id"])
                if data.get("destination_connection_id")
                else None
            ),
            tags=data.get("tags"),
            incremental_config=data.get("incremental_config"),
            actor_user_id=api_key.user_id,
        )
    except InsufficientRoleError:
        raise  # §7.1 belongs to api_middleware -- see create_connection
    # core#1569 AC3. Was `except (ValueError, Exception)`, which rendered `str(exc)` of ANY
    # exception to the caller -- so a KeyError in a service became a 400 carrying text nobody
    # wrote for a user. `UserFacingError` is the marker that exists for exactly this decision
    # (`datanika/errors.py`); anything outside it now reaches `api_middleware` and stays a 500.
    except UserFacingError as exc:
        return _error(400, str(exc))
    _audit(
        session,
        api_key.org_id,
        api_key.user_id,
        AuditAction.CREATE,
        "transformation",
        resource_id=t.id,
        new_values={"name": t.name, "materialization": t.materialization.value},
        api_key_id=api_key.id,
    )
    return JSONResponse(_ser_transformation(t), status_code=201)


@api_endpoint(required_scope="transformations:write")
def update_transformation(request, api_key, session):
    tid = int(request.path_params["id"])
    data = _body_sync(request)
    existing = _transform_svc.get_transformation(session, api_key.org_id, tid)
    was_name = existing.name if existing is not None else None
    was_mat = existing.materialization.value if existing is not None else None
    was_desc = existing.description if existing is not None else None
    was_sql = existing.sql_body if existing is not None else None
    was_schema = existing.schema_name if existing is not None else None
    was_tests = copy.deepcopy(existing.tests_config) if existing is not None else None
    was_tags = copy.deepcopy(existing.tags) if existing is not None else None
    was_inc = copy.deepcopy(existing.incremental_config) if existing is not None else None
    was_dest = existing.destination_connection_id if existing is not None else None
    kwargs = {}
    for key in (
        "name",
        "description",
        "sql_body",
        "schema_name",
        "tests_config",
        "tags",
        "incremental_config",
    ):
        if key in data:
            kwargs[key] = data[key]
    if "materialization" in data:
        try:
            kwargs["materialization"] = Materialization(data["materialization"])
        except ValueError:
            return _error(400, f"Invalid materialization: {data['materialization']}")
    if "destination_connection_id" in data:
        kwargs["destination_connection_id"] = (
            int(data["destination_connection_id"]) if data["destination_connection_id"] else None
        )
    try:
        t = _transform_svc.update_transformation(
            session, api_key.org_id, tid, actor_user_id=api_key.user_id, **kwargs
        )
    except InsufficientRoleError:
        raise  # §7.1 belongs to api_middleware -- see create_connection
    except ValueError as exc:
        return _error(400, str(exc))
    if t is None:
        return _error(404, "Transformation not found")
    # §9.6. SQL and tests are compared and never stored. The row carries the
    # twin's keys (transformation_state.py).
    if existing is not None and (
        t.name != was_name
        or t.materialization.value != was_mat
        or t.description != was_desc
        or t.sql_body != was_sql
        or t.schema_name != was_schema
        or t.tests_config != was_tests
        or t.tags != was_tags
        or t.incremental_config != was_inc
        or t.destination_connection_id != was_dest
    ):
        _audit(
            session,
            api_key.org_id,
            api_key.user_id,
            AuditAction.UPDATE,
            "transformation",
            resource_id=t.id,
            old_values={"name": was_name, "materialization": was_mat},
            new_values={"name": t.name, "materialization": t.materialization.value},
            api_key_id=api_key.id,
        )
    return JSONResponse(_ser_transformation(t))


@api_endpoint(required_scope="transformations:write")
def delete_transformation(request, api_key, session):
    tid = int(request.path_params["id"])
    existing = _transform_svc.get_transformation(session, api_key.org_id, tid)
    was = (
        {"name": existing.name, "materialization": existing.materialization.value}
        if existing is not None
        else None
    )
    if not _transform_svc.delete_transformation(
        session, api_key.org_id, tid, actor_user_id=api_key.user_id
    ):
        return _error(404, "Transformation not found")
    _audit(
        session,
        api_key.org_id,
        api_key.user_id,
        AuditAction.DELETE,
        "transformation",
        resource_id=tid,
        old_values=was,
        api_key_id=api_key.id,
    )
    return JSONResponse({"deleted": True})


@api_endpoint(required_scope="transformations:write")
async def trigger_transformation(request, api_key, session):
    tid = int(request.path_params["id"])
    t = _transform_svc.get_transformation(session, api_key.org_id, tid)
    if t is None:
        return _error(404, "Transformation not found")
    run = _exec_svc.create_requested_run(
        session, api_key.org_id, NodeType.TRANSFORMATION, tid, actor_user_id=api_key.user_id
    )
    # §2.1. Same commit as the run row. §9.7: no UI twin, resource is the
    # transformation that was started.
    _audit(
        session,
        api_key.org_id,
        api_key.user_id,
        AuditAction.RUN,
        "transformation",
        resource_id=tid,
        new_values={"target_type": "transformation", "target_id": tid},
        api_key_id=api_key.id,
    )
    session.commit()
    from datanika.tasks.transformation_tasks import run_transformation_task

    run_transformation_task.delay(run_id=run.id, org_id=api_key.org_id)
    return await _trigger_and_maybe_wait(request, api_key, run)


@api_endpoint(required_scope="transformations:read")
def compile_transformation_endpoint(request, api_key, session):
    """POST /api/v1/transformations/{id}/compile — dbt compile only.

    Agent uses this to validate Jinja + ref/source resolution before
    triggering a full run. No warehouse execution, no side effects
    beyond writing the tenant model file to disk.
    """
    from datanika.services.transformation_compile import (
        TransformationNotFoundError,
        compile_transformation,
    )

    tid = int(request.path_params["id"])
    try:
        result = compile_transformation(session, api_key.org_id, tid)
    except TransformationNotFoundError:
        return _error(404, "Transformation not found")

    if not result.success:
        payload: dict = {}
        if result.line is not None:
            payload["line"] = result.line
        if result.column is not None:
            payload["column"] = result.column
        return _typed_error(
            400,
            "compilation_error",
            result.error_message or "Compilation failed",
            **payload,
        )

    return JSONResponse(
        {
            "compiled_sql": result.compiled_sql,
            "node": result.node,
        }
    )


@api_endpoint(required_scope="transformations:read")
def preview_transformation_endpoint(request, api_key, session):
    """POST /api/v1/transformations/{id}/preview — compile + execute.

    Body: ``{"limit"?: int}`` (default 100, max 1000).

    Returns first N rows from the compiled SQL wrapped in a
    ``SELECT * FROM (...) LIMIT N`` subquery (defense-in-depth: the
    read-only SQL guard re-validates even after dbt compile).
    """
    from datanika.services.transformation_compile import (
        DEFAULT_PREVIEW_LIMIT,
        MissingDestinationError,
        TransformationNotFoundError,
        preview_transformation,
    )

    tid = int(request.path_params["id"])
    data = _body_sync(request)
    limit = data.get("limit", DEFAULT_PREVIEW_LIMIT)
    if not isinstance(limit, int):
        try:
            limit = int(limit)
        except (TypeError, ValueError):
            return _typed_error(400, "invalid_request", "limit must be an integer")

    try:
        result = preview_transformation(session, api_key.org_id, tid, limit=limit)
    except TransformationNotFoundError:
        return _error(404, "Transformation not found")
    except MissingDestinationError as exc:
        return _typed_error(400, "missing_destination", str(exc))

    if not result.success:
        return _typed_error(
            400,
            result.error_code or "preview_failed",
            result.error_message or "Preview failed",
        )

    return JSONResponse(
        {
            "columns": result.columns,
            "rows": result.rows,
            "row_count": result.row_count,
            "truncated": result.truncated,
        }
    )


# ---------------------------------------------------------------------------
# Schedules
# ---------------------------------------------------------------------------


@api_endpoint(required_scope="schedules:read")
def list_schedules(request, api_key, session):
    items = _get_schedule_svc().list_schedules(session, api_key.org_id)
    return JSONResponse({"items": [_ser_schedule(s) for s in items]})


@api_endpoint(required_scope="schedules:read")
def get_schedule(request, api_key, session):
    sid = int(request.path_params["id"])
    s = _get_schedule_svc().get_schedule(session, api_key.org_id, sid)
    if s is None:
        return _error(404, "Schedule not found")
    return JSONResponse(_ser_schedule(s))


@api_endpoint(required_scope="schedules:write")
def create_schedule(request, api_key, session):
    data = _body_sync(request)
    if not data.get("target_type") or not data.get("target_id") or not data.get("cron_expression"):
        return _error(400, "target_type, target_id, and cron_expression are required")
    try:
        target_type = NodeType(data["target_type"])
    except ValueError:
        return _error(400, f"Invalid target_type: {data['target_type']}")
    try:
        s = _get_schedule_svc().create_schedule(
            session,
            api_key.org_id,
            target_type=target_type,
            target_id=int(data["target_id"]),
            cron_expression=data["cron_expression"],
            timezone=data.get("timezone", "UTC"),
            is_active=data.get("is_active", True),
            actor_user_id=api_key.user_id,
        )
    except InsufficientRoleError:
        # §7.1 belongs to api_middleware. `InsufficientRoleError` is a `UserFacingError`,
        # which is a `ValueError`, so the handler below would turn a permissions refusal
        # into a 400 and the 403 carrying `required_role` would never be produced.
        # Found by AC6 driving the endpoint, not by reading excepts (ENGINEERING_RULES §57).
        raise
    # core#1569 AC3. Was `except (ValueError, Exception)`, which rendered `str(exc)` of ANY
    # exception to the caller -- so a KeyError in a service became a 400 carrying text nobody
    # wrote for a user. `UserFacingError` is the marker that exists for exactly this decision
    # (`datanika/errors.py`); anything outside it now reaches `api_middleware` and stays a 500.
    except UserFacingError as exc:
        return _error(400, str(exc))
    # The UI twin names the target; this route has no display name, so the
    # row names the target by type and id (schedule_state.py).
    _audit(
        session,
        api_key.org_id,
        api_key.user_id,
        AuditAction.CREATE,
        "schedule",
        resource_id=s.id,
        new_values={
            "cron": s.cron_expression,
            "timezone": s.timezone,
            "is_active": s.is_active,
            "target_type": s.target_type.value,
            "target_id": s.target_id,
        },
        api_key_id=api_key.id,
    )
    return JSONResponse(_ser_schedule(s), status_code=201)


@api_endpoint(required_scope="schedules:write")
def update_schedule(request, api_key, session):
    sid = int(request.path_params["id"])
    data = _body_sync(request)
    existing = _get_schedule_svc().get_schedule(session, api_key.org_id, sid)
    was_cron = existing.cron_expression if existing is not None else None
    was_tz = existing.timezone if existing is not None else None
    was_active = existing.is_active if existing is not None else None
    was_type = existing.target_type.value if existing is not None else None
    was_tid = existing.target_id if existing is not None else None
    kwargs = {}
    for key in ("cron_expression", "timezone", "is_active"):
        if key in data:
            kwargs[key] = data[key]
    try:
        s = _get_schedule_svc().update_schedule(
            session, api_key.org_id, sid, **kwargs, actor_user_id=api_key.user_id
        )
    except InsufficientRoleError:
        raise  # §7.1 belongs to api_middleware -- see create_connection
    except ValueError as exc:
        return _error(400, str(exc))
    if s is None:
        return _error(404, "Schedule not found")
    # §9.6. Timezone is not on the UI twin and is on this row, because a
    # timezone-only edit would otherwise record identical cron and is_active.
    if existing is not None and (
        s.cron_expression != was_cron or s.timezone != was_tz or s.is_active != was_active
    ):
        _audit(
            session,
            api_key.org_id,
            api_key.user_id,
            AuditAction.UPDATE,
            "schedule",
            resource_id=s.id,
            old_values={
                "cron": was_cron,
                "timezone": was_tz,
                "is_active": was_active,
                "target_type": was_type,
                "target_id": was_tid,
            },
            new_values={
                "cron": s.cron_expression,
                "timezone": s.timezone,
                "is_active": s.is_active,
                "target_type": s.target_type.value,
                "target_id": s.target_id,
            },
            api_key_id=api_key.id,
        )
    return JSONResponse(_ser_schedule(s))


@api_endpoint(required_scope="schedules:write")
def delete_schedule(request, api_key, session):
    sid = int(request.path_params["id"])
    existing = _get_schedule_svc().get_schedule(session, api_key.org_id, sid)
    was = (
        {"cron": existing.cron_expression, "is_active": existing.is_active}
        if existing is not None
        else None
    )
    if not _get_schedule_svc().delete_schedule(
        session, api_key.org_id, sid, actor_user_id=api_key.user_id
    ):
        return _error(404, "Schedule not found")
    _audit(
        session,
        api_key.org_id,
        api_key.user_id,
        AuditAction.DELETE,
        "schedule",
        resource_id=sid,
        old_values=was,
        api_key_id=api_key.id,
    )
    return JSONResponse({"deleted": True})


# ---------------------------------------------------------------------------
# Runs
# ---------------------------------------------------------------------------


@api_endpoint(required_scope="runs:read")
def list_runs(request, api_key, session):
    target_type = request.query_params.get("target_type")
    target_id = request.query_params.get("target_id")
    status = request.query_params.get("status")
    limit = request.query_params.get("limit", "50")

    kwargs = {}
    if target_type:
        try:
            kwargs["target_type"] = NodeType(target_type)
        except ValueError:
            return _error(400, f"Invalid target_type: {target_type}")
    if target_id:
        kwargs["target_id"] = int(target_id)
    if status:
        try:
            kwargs["status"] = RunStatus(status)
        except ValueError:
            return _error(400, f"Invalid status: {status}")
    kwargs["limit"] = min(int(limit), 200)

    items = _exec_svc.list_runs(session, api_key.org_id, **kwargs)
    return JSONResponse({"items": [_ser_run(r) for r in items]})


@api_endpoint(required_scope="runs:read")
def get_run(request, api_key, session):
    run_id = int(request.path_params["id"])
    run = _exec_svc.get_run(session, api_key.org_id, run_id)
    if run is None:
        return _error(404, "Run not found")
    return JSONResponse(_ser_run(run))


@api_endpoint(required_scope="runs:read")
def get_run_logs(request, api_key, session):
    run_id = int(request.path_params["id"])
    run = _exec_svc.get_run(session, api_key.org_id, run_id)
    if run is None:
        return _error(404, "Run not found")
    return JSONResponse({"run_id": run.id, "logs": run.logs or ""})


def _audit_run_cancel(session, api_key, run_id: int, was, now) -> None:
    """Record an API cancel the way the UI door records a UI one (SPEC_AUDIT_TRAIL §8.4).

    Both doors call the same ``ExecutionService.cancel_run``, and until core#1533 only the UI one
    wrote a row — so the same action was recorded or not **according to which door it came
    through**. §1: *an absent log is not consulted, a lying one is believed.* A table holding
    **some** cancels answers *"who stopped run 42?"* with a well-formed silence that reads as
    *"nobody did."*

    ``"update"``, never a new ``cancel`` member: §2.2 binds the action to an ``AuditAction``
    member, and the UI door already writes ``"update"`` for this transition — a second vocabulary
    for one action splits the filter.

    ⚠️ **``api_key_id`` and never the key's NAME** (§8.6). A name is user-chosen free text and can
    contain anything, including an email address, and ``redact_pii_payload`` is **nominal** — it
    matches key *names*, so personal data arriving under ``api_key_name`` would be invisible to it.
    The id is what stays resolvable. The UI door's row carries no ``api_key_id`` at all, which is
    deliberate: no key acted, and ``api_key_id: null`` would assert one was involved and was empty.
    **The presence of the field is itself the signal for which door was used.**

    The swallow mirrors ``BaseState._audit`` rather than inventing a second policy for this door
    (core#723: *"audit logging must never break the operation it describes; the LOG is what makes
    it safe"*). ⚠️ It is a narrower guarantee than it looks: ``log_action`` flushes, so a failure
    that leaves the session unusable still fails the caller's commit. It protects against a bad
    payload, not against a broken session.
    """
    try:
        AuditService().log_action(
            session,
            api_key.org_id,
            api_key.user_id,
            AuditAction.UPDATE,
            "run",
            resource_id=run_id,
            old_values={"status": was.value},
            new_values={"status": now.value, "api_key_id": api_key.id},
        )
    except Exception:
        logger.exception(
            "Audit write failed and was dropped: api cancel run=%s org=%s key=%s",
            run_id,
            api_key.org_id,
            api_key.id,
        )


@api_endpoint(required_scope="runs:write")
def cancel_run(request, api_key, session):
    """POST /api/v1/runs/{id}/cancel — cancel a pending or running run."""
    run_id = int(request.path_params["id"])
    run = _exec_svc.get_run(session, api_key.org_id, run_id)
    if run is None:
        return _error(404, "Run not found")
    if run.status not in CANCELLABLE_RUN_STATUSES:
        return _typed_error(
            409,
            "not_cancellable",
            f"Run is already {run.status.value} and cannot be cancelled",
        )
    # 🚨 SPEC_AUDIT_TRAIL §8.5. Read the status into a scalar BEFORE the call. `run` came from
    # this handler's own `get_run` on this session, so under one identity map it is very likely
    # the SAME OBJECT the service mutates — `run.status` afterwards yields the NEW status and the
    # row would record `old == new`: a transition that never happened, filed under the name of
    # somebody who did something else. `run_state.py:233-236` works around the same hazard.
    # The wrong version reads perfectly here, which is why this comment exists.
    was = run.status
    cancelled = _exec_svc.cancel_run(session, api_key.org_id, run_id, actor_user_id=api_key.user_id)
    if cancelled is None:
        # §1a. The only way to reach this is the run finishing between the check above and
        # `cancel_run`'s own — an ordinary race on a busy worker, which is a `409`, not a
        # server fault. Reporting it as a 500 pointed the caller at us for their own timing.
        return _typed_error(
            409, "not_cancellable", "Run reached a terminal status before it could be cancelled"
        )
    # Conditional on a REAL transition, exactly as the UI door is (§8.4). `CANCELLING` is itself
    # in `CANCELLABLE_RUN_STATUSES`, so the guard above lets a second stop through and the service
    # returns the run unchanged — an unconditional write files a `cancelling -> cancelling` row
    # asserting something that did not happen, and §1 is explicit that inventing transitions is
    # the worse of the two failure modes, not the safer one.
    if cancelled.status != was:
        _audit_run_cancel(session, api_key, run_id, was, cancelled.status)
    # SPEC_RUN_CANCELLATION §5.2 / AC10 / AC12: the body is still the run, and it also says what
    # cancelling did and did not do — a `200` alone is exactly what this endpoint returned while
    # it cancelled nothing. The same words as the /runs dialog (`services/run_cancellation.py`).
    return JSONResponse({**_ser_run(cancelled), "notice": cancellation_notice()})


# ---------------------------------------------------------------------------
# Catalog
# ---------------------------------------------------------------------------


@api_endpoint(required_scope="catalog:read")
def list_catalog_entries(request, api_key, session):
    """List catalog entries for the org. Optional filters: entry_type,
    schema, connection_id."""
    entry_type_str = request.query_params.get("entry_type")
    schema_filter = request.query_params.get("schema")
    connection_id_str = request.query_params.get("connection_id")

    entry_type = None
    if entry_type_str:
        try:
            entry_type = CatalogEntryType(entry_type_str)
        except ValueError:
            return _error(400, f"Invalid entry_type: {entry_type_str}")

    items = CatalogService.list_entries(session, api_key.org_id, entry_type=entry_type)

    if schema_filter:
        items = [e for e in items if e.schema_name == schema_filter]
    if connection_id_str:
        try:
            cid = int(connection_id_str)
        except ValueError:
            return _error(400, "connection_id must be an integer")
        items = [e for e in items if e.connection_id == cid]

    return JSONResponse({"items": [_ser_catalog_entry(e) for e in items]})


@api_endpoint(required_scope="catalog:read")
def get_catalog_entry(request, api_key, session):
    entry_id = int(request.path_params["id"])
    entry = CatalogService.get_entry(session, api_key.org_id, entry_id)
    if entry is None:
        return _error(404, "Catalog entry not found")
    return JSONResponse(_ser_catalog_entry(entry))


# ---------------------------------------------------------------------------
# In-App Notifications
# ---------------------------------------------------------------------------


def _ser_notification(n):
    return {
        "id": n.id,
        "type": n.type.value,
        "title": n.title,
        "message": n.message,
        "resource_type": n.resource_type,
        "resource_id": n.resource_id,
        "read_at": n.read_at.isoformat() if n.read_at else None,
        "created_at": n.created_at.isoformat() if n.created_at else None,
    }


@api_endpoint(required_scope="notifications:read")
def list_in_app_notifications(request, api_key, session):
    from datanika.services.in_app_notification_service import InAppNotificationService

    unread_only = request.query_params.get("unread_only", "").lower() in ("true", "1")
    limit = min(int(request.query_params.get("limit", "20")), 100)
    offset = int(request.query_params.get("offset", "0"))

    svc = InAppNotificationService()
    items = svc.list_for_user(
        session,
        api_key.org_id,
        api_key.user_id,
        unread_only=unread_only,
        limit=limit,
        offset=offset,
    )
    total = svc.total_count(
        session,
        api_key.org_id,
        api_key.user_id,
        unread_only=unread_only,
    )
    unread = svc.unread_count(session, api_key.org_id, api_key.user_id)
    return JSONResponse(
        {
            "items": [_ser_notification(n) for n in items],
            "total": total,
            "unread_count": unread,
        }
    )


@api_endpoint(required_scope="notifications:read")
def get_unread_count(request, api_key, session):
    from datanika.services.in_app_notification_service import InAppNotificationService

    count = InAppNotificationService.unread_count(
        session,
        api_key.org_id,
        api_key.user_id,
    )
    return JSONResponse({"count": count})


@api_endpoint(required_scope="notifications:write")
def mark_notification_read(request, api_key, session):
    from datanika.services.in_app_notification_service import InAppNotificationService

    nid = int(request.path_params["id"])
    notif, transitioned = InAppNotificationService.mark_read_status(
        session, nid, api_key.org_id, api_key.user_id
    )
    if notif is None:
        return _error(404, "Notification not found")
    # Additive (#1548 AC3): every existing field is unchanged, and `marked` counts what THIS call
    # changed -- 1 on a real unread->read transition, 0 on a re-mark. Same reading as
    # mark_all_read's {"marked": n}. `read_at` now stays at the first read rather than being
    # overwritten, so the pair tells a client both when the user first saw it and whether this
    # call did anything.
    return JSONResponse({**_ser_notification(notif), "marked": 1 if transitioned else 0})


@api_endpoint(required_scope="notifications:write")
def mark_all_notifications_read(request, api_key, session):
    from datanika.services.in_app_notification_service import InAppNotificationService

    count = InAppNotificationService.mark_all_read(
        session,
        api_key.org_id,
        api_key.user_id,
    )
    return JSONResponse({"marked": count})


@api_endpoint(required_scope="notifications:write")
def dismiss_notification(request, api_key, session):
    from datanika.services.in_app_notification_service import InAppNotificationService

    nid = int(request.path_params["id"])
    if not InAppNotificationService.dismiss(session, nid, api_key.org_id, api_key.user_id):
        return _error(404, "Notification not found")
    return JSONResponse({"deleted": True})


# ---------------------------------------------------------------------------
# Notification Channels
# ---------------------------------------------------------------------------


def _may_read_channel_config(session, api_key) -> bool:
    """True when the key owner's CURRENT role reaches the channel threshold (`admin`, §2)."""
    try:
        assert_org_role(
            session,
            api_key.org_id,
            api_key.user_id,
            required="admin",
            operation="read_channel_config",
        )
    except InsufficientRoleError:
        return False
    return True


@api_endpoint(required_scope="notifications:read")
def list_notification_channels(request, api_key, session):
    items = _notif_svc.list_channels(session, api_key.org_id)
    reveal = _may_read_channel_config(session, api_key)
    return JSONResponse({"items": [_ser_channel(ch, reveal_config=reveal) for ch in items]})


@api_endpoint(required_scope="notifications:read")
def get_notification_channel(request, api_key, session):
    cid = int(request.path_params["id"])
    ch = _notif_svc._get_channel(session, cid, api_key.org_id)
    if ch is None:
        return _error(404, "Notification channel not found")
    return JSONResponse(_ser_channel(ch, reveal_config=_may_read_channel_config(session, api_key)))


@api_endpoint(required_scope="notifications:write")
def create_notification_channel(request, api_key, session):
    data = _body_sync(request)
    if not data.get("name") or not data.get("channel_type"):
        return _error(400, "name and channel_type are required")
    try:
        ct = ChannelType(data["channel_type"])
    except ValueError:
        return _error(400, f"Invalid channel_type: {data['channel_type']}")
    try:
        ch = _notif_svc.create_channel(
            session,
            api_key.org_id,
            name=data["name"],
            channel_type=ct,
            config=data.get("config", {}),
            events=data.get("events", []),
            actor_user_id=api_key.user_id,
        )
    except InsufficientRoleError:
        raise  # §7.1 belongs to api_middleware -- see create_connection
    except ValueError as exc:
        return _error(400, str(exc))
    _audit(
        session,
        api_key.org_id,
        api_key.user_id,
        AuditAction.CREATE,
        "notification_channel",
        resource_id=ch.id,
        new_values={"name": ch.name, "type": ch.channel_type.value},
        api_key_id=api_key.id,
    )
    return JSONResponse(_ser_channel(ch), status_code=201)


@api_endpoint(required_scope="notifications:write")
def update_notification_channel(request, api_key, session):
    cid = int(request.path_params["id"])
    data = _body_sync(request)
    existing = _notif_svc.get_channel(session, cid, api_key.org_id)
    was_name = existing.name if existing is not None else None
    was_active = existing.is_active if existing is not None else None
    was_events = copy.deepcopy(existing.events) if existing is not None else None
    was_config = copy.deepcopy(existing.config) if existing is not None else None
    kwargs = {}
    for key in ("name", "config", "events", "is_active"):
        if key in data:
            kwargs[key] = data[key]
    try:
        ch = _notif_svc.update_channel(
            session, cid, api_key.org_id, actor_user_id=api_key.user_id, **kwargs
        )
    except InsufficientRoleError:
        raise  # §7.1 belongs to api_middleware -- see create_connection
    except ValueError as exc:
        return _error(400, str(exc))
    if ch is None:
        return _error(404, "Notification channel not found")
    # §9.6 and §9.9. Config is a credential: compared, never stored. The UI
    # toggle writes nothing; this route still writes when is_active changes.
    if existing is not None and (
        ch.name != was_name
        or ch.is_active != was_active
        or ch.events != was_events
        or ch.config != was_config
    ):
        _audit(
            session,
            api_key.org_id,
            api_key.user_id,
            AuditAction.UPDATE,
            "notification_channel",
            resource_id=ch.id,
            old_values={"name": was_name, "is_active": was_active},
            new_values={"name": ch.name, "is_active": ch.is_active},
            api_key_id=api_key.id,
        )
    return JSONResponse(_ser_channel(ch))


@api_endpoint(required_scope="notifications:write")
def delete_notification_channel(request, api_key, session):
    cid = int(request.path_params["id"])
    existing = _notif_svc.get_channel(session, cid, api_key.org_id)
    was = {"name": existing.name} if existing is not None else None
    if not _notif_svc.delete_channel(session, cid, api_key.org_id, actor_user_id=api_key.user_id):
        return _error(404, "Notification channel not found")
    _audit(
        session,
        api_key.org_id,
        api_key.user_id,
        AuditAction.DELETE,
        "notification_channel",
        resource_id=cid,
        old_values=was,
        api_key_id=api_key.id,
    )
    return JSONResponse({"deleted": True})


# ---------------------------------------------------------------------------
# Bulk import — POST /api/v1/import (#131)
# ---------------------------------------------------------------------------


#: The name rule each import section's own service applies (core#1440).
#:
#: ⚠️ **Taken from the service, never restated here.** The defect this closes was the validator and
#: the creator disagreeing about what a valid name is: the validator checked presence and
#: uniqueness, the service applied the rule, and the rule's refusal had no path to a response. A
#: second copy of the rule in this module would be the same defect with a slower fuse.
#:
#: ⚠️ **A section absent here has no name rule in its service.** `pipelines` is absent for that
#: reason and not by oversight — `PipelineService` validates `models`, never the name — and
#: inventing a rule here would refuse payloads the rest of the product accepts.
_IMPORT_NAME_RULES = {
    "connections": validate_connection_name,
    "uploads": validate_upload_name,
    "transformations": TransformationService.validate_model_name,
}


def _invalid_name_error(section: str, index: int, name) -> list[dict]:
    """The section's own rule, applied to one name, as zero or one error dict.

    The name is in the message because the rules differ per section — a model name takes
    underscores and a connection name does not — so *which* name was refused is half the answer.
    """
    rule = _IMPORT_NAME_RULES.get(section)
    if rule is None:
        return []
    try:
        rule(str(name))
    except UserFacingError as exc:
        return [
            {
                "code": "INVALID_NAME",
                "message": f"{section}[{index}]: invalid name '{name}': {exc}",
            }
        ]
    return []


#: The sections ``_execute_validated_import`` creates from, in phase order.
_IMPORT_SECTIONS = ("connections", "uploads", "pipelines", "transformations")

#: The object cap also counts the project sections (SPEC_DBT_PROJECT_AND_DOWNSTREAM).
_IMPORT_CAP_SECTIONS = _IMPORT_SECTIONS + ("macros", "packages", "snapshots", "tests")

#: Ceiling on how many objects one import call may create, summed across every section (#1549).
#:
#: The four phases in ``_execute_validated_import`` are sequential bare loops inside a single
#: transaction, so with no ceiling one request creates an arbitrary number of rows and holds that
#: transaction open for as long as it takes. Only ``connections`` is bounded by anything today, and
#: only on the cloud edition, where ``max_connections`` is enforced per plan on
#: ``connection.before_create``; uploads, pipelines and transformations are bounded by nothing.
#:
#: 1000 sits well above any plausible real workspace -- the largest published plan allows 50
#: connections, and a large dbt project is a few hundred models -- while still bounding the worst
#: case. It also keeps ``SPEC_AUDIT_TRAIL`` §9.8's one-row-per-import-with-counts ruling honest:
#: that row records counts rather than names, which is a faithful summary at this scale and would
#: stop being one at 12,000. Raising it is a product decision, not a tuning knob.
MAX_IMPORT_OBJECTS = 1000


def _validate_import_payload(data: dict, existing_conn_names: dict[str, int]) -> list[dict]:
    """Validate the entire import payload and return a list of error dicts.

    ``existing_conn_names`` maps connection name → id for connections
    already present in the org.
    """
    from datanika.services.dbt_project_import import (
        refused_import_key_errors,
        validate_project_sections,
    )

    # A refused key is a 400 for the whole document and creates nothing. It is
    # returned alone, before the cap, so the two answers are not mixed.
    refused = refused_import_key_errors(data)
    if refused:
        return refused

    # --- per-call object cap (#1549) ---
    # First, and returned ALONE. First because the phases that follow are sequential, so a refusal
    # has to land before phase 1 creates anything -- a refusal during phase 3 would leave phases 1
    # and 2 applied. Alone because per-item validation on an oversized payload answers an unbounded
    # request with an unbounded response, which is the same defect one layer up.
    per_section: dict[str, int] = {}
    for section in _IMPORT_CAP_SECTIONS:
        value = data.get(section)
        if isinstance(value, list):
            per_section[section] = len(value)
    total = sum(per_section.values())
    if total > MAX_IMPORT_OBJECTS:
        breakdown = ", ".join(f"{n} {s}" for s, n in per_section.items() if n)
        return [
            {
                "code": "IMPORT_TOO_LARGE",
                "message": (
                    f"this import carries {total} objects ({breakdown}); one call may create at "
                    f"most {MAX_IMPORT_OBJECTS}. Split it into smaller imports."
                ),
            }
        ]

    errors: list[dict] = []

    # --- connections ---
    conn_names_in_payload: set[str] = set()
    for i, c in enumerate(data.get("connections", [])):
        name = c.get("name")
        if not name or not str(name).strip():
            errors.append(
                {"code": "MISSING_FIELD", "message": f"connections[{i}]: name is required"}
            )
            continue
        ct = c.get("connection_type")
        if not ct:
            errors.append(
                {
                    "code": "MISSING_FIELD",
                    "message": f"connections[{i}]: connection_type is required",
                }
            )
        else:
            try:
                ConnectionType(ct)
            except ValueError:
                errors.append(
                    {
                        "code": "INVALID_CONNECTION_TYPE",
                        "message": f"connections[{i}]: invalid connection_type '{ct}'",
                    }
                )
        if not isinstance(c.get("config"), dict):
            errors.append(
                {
                    "code": "MISSING_FIELD",
                    "message": f"connections[{i}]: config (object) is required",
                }
            )
        errors.extend(_invalid_name_error("connections", i, name))
        if name in conn_names_in_payload:
            errors.append(
                {"code": "DUPLICATE_NAME", "message": f"connections[{i}]: duplicate name '{name}'"}
            )
        else:
            conn_names_in_payload.add(name)

    # Build a combined name set for cross-reference checks
    all_conn_names = set(existing_conn_names.keys()) | conn_names_in_payload

    # --- uploads ---
    upload_names: set[str] = set()
    for i, u in enumerate(data.get("uploads", [])):
        name = u.get("name")
        if not name or not str(name).strip():
            errors.append({"code": "MISSING_FIELD", "message": f"uploads[{i}]: name is required"})
        elif name in upload_names:
            errors.append(
                {"code": "DUPLICATE_NAME", "message": f"uploads[{i}]: duplicate name '{name}'"}
            )
        else:
            errors.extend(_invalid_name_error("uploads", i, name))
            upload_names.add(name)
        for ref_field in ("source_connection_name", "destination_connection_name"):
            ref = u.get(ref_field)
            if not ref:
                errors.append(
                    {"code": "MISSING_FIELD", "message": f"uploads[{i}]: {ref_field} is required"}
                )
            elif ref not in all_conn_names:
                errors.append(
                    {
                        "code": "UNKNOWN_CONNECTION_REF",
                        "message": f"uploads[{i}]: {ref_field} '{ref}' not found",
                    }
                )

    # --- pipelines ---
    pipeline_names: set[str] = set()
    for i, p in enumerate(data.get("pipelines", [])):
        name = p.get("name")
        if not name or not str(name).strip():
            errors.append({"code": "MISSING_FIELD", "message": f"pipelines[{i}]: name is required"})
        elif name in pipeline_names:
            errors.append(
                {"code": "DUPLICATE_NAME", "message": f"pipelines[{i}]: duplicate name '{name}'"}
            )
        else:
            pipeline_names.add(name)
        ref = p.get("destination_connection_name")
        if not ref:
            errors.append(
                {
                    "code": "MISSING_FIELD",
                    "message": f"pipelines[{i}]: destination_connection_name is required",
                }
            )
        elif ref not in all_conn_names:
            errors.append(
                {
                    "code": "UNKNOWN_CONNECTION_REF",
                    "message": f"pipelines[{i}]: destination_connection_name '{ref}' not found",
                }
            )
        cmd = p.get("command")
        if cmd:
            try:
                DbtCommand(cmd)
            except ValueError:
                errors.append(
                    {
                        "code": "INVALID_ENUM_VALUE",
                        "message": f"pipelines[{i}]: invalid command '{cmd}'",
                    }
                )

    # --- transformations ---
    transform_names: set[str] = set()
    for i, t in enumerate(data.get("transformations", [])):
        name = t.get("name")
        if not name or not str(name).strip():
            errors.append(
                {"code": "MISSING_FIELD", "message": f"transformations[{i}]: name is required"}
            )
        elif name in transform_names:
            errors.append(
                {
                    "code": "DUPLICATE_NAME",
                    "message": f"transformations[{i}]: duplicate name '{name}'",
                }
            )
        else:
            errors.extend(_invalid_name_error("transformations", i, name))
            transform_names.add(name)
        if not t.get("sql_body"):
            errors.append(
                {"code": "MISSING_FIELD", "message": f"transformations[{i}]: sql_body is required"}
            )
        mat = t.get("materialization")
        if mat:
            try:
                Materialization(mat)
            except ValueError:
                errors.append(
                    {
                        "code": "INVALID_ENUM_VALUE",
                        "message": f"transformations[{i}]: invalid materialization '{mat}'",
                    }
                )

    errors.extend(validate_project_sections(data))
    return errors


#: core#681. The two import routes create resources in four subsystems, so they cannot declare ONE
#: `required_scope` on `api_endpoint`. Their scopes are checked here, per section the payload
#: carries, before anything is read or created. The role thresholds stay in the services
#: (SPEC_SERVICE_AUTHORIZATION §4).
_IMPORT_SECTION_SCOPES = {
    "connections": "connections:write",
    "uploads": "uploads:write",
    "pipelines": "pipelines:write",
    "transformations": "transformations:write",
}


def _import_scope_refusal(api_key, data: dict) -> JSONResponse | None:
    """`403 insufficient_scope` naming every write scope the payload needs and the key lacks.

    ``scopes=None`` is an unscoped key, which holds every scope -- the reading
    `ApiKeyService.authenticate_api_key` applies. The scopes are a FIELD, like §7.1's
    `required_role`, so a script can act on them without parsing prose.
    """
    if api_key.scopes is None:
        return None
    from datanika.services.dbt_project_import import FILE_IMPORT_SECTIONS

    missing: list[str] = []
    for section, scope in _IMPORT_SECTION_SCOPES.items():
        if data.get(section) and scope not in api_key.scopes and scope not in missing:
            missing.append(scope)
    # An empty list is still "sent" for the project sections. ``data.get`` is
    # false for ``[]``, which would let ``packages: []`` through without
    # ``transformations:write``.
    for section in FILE_IMPORT_SECTIONS:
        scope = "transformations:write"
        if (
            section in data
            and data[section] is not None
            and scope not in api_key.scopes
            and scope not in missing
        ):
            missing.append(scope)
    if not missing:
        return None
    return _typed_error(
        403,
        "insufficient_scope",
        "This import creates resources the API key has no write scope for.",
        required_scopes=missing,
    )


def _execute_validated_import(
    session, org_id: int, data: dict, *, actor_user_id: int
) -> dict[str, list[int]]:
    """Phase-1..4 creation shared by JSON and YAML import endpoints.

    Caller must have already validated ``data`` via
    ``_validate_import_payload`` — this function assumes the payload is
    shape-correct and proceeds atomically (SQLAlchemy session manages the
    transaction). Returns a ``{"connections": [ids], ...}`` dict.
    """
    existing_conns = _get_conn_svc().list_connections(session, org_id)
    existing_conn_names: dict[str, int] = {c.name: c.id for c in existing_conns}

    created: dict[str, list[int]] = {
        "connections": [],
        "uploads": [],
        "pipelines": [],
        "transformations": [],
    }

    # --- Phase 1: create connections ---
    conn_name_to_id: dict[str, int] = dict(existing_conn_names)
    for c in data.get("connections", []):
        conn = _get_conn_svc().create_connection(
            session,
            org_id,
            name=c["name"],
            connection_type=ConnectionType(c["connection_type"]),
            config=c["config"],
            actor_user_id=actor_user_id,
        )
        session.flush()
        conn_name_to_id[c["name"]] = conn.id
        created["connections"].append(conn.id)

    # --- Phase 2: create uploads ---
    for u in data.get("uploads", []):
        upload = _get_upload_svc().create_upload(
            session,
            org_id,
            name=u["name"],
            description=u.get("description"),
            source_connection_id=conn_name_to_id[u["source_connection_name"]],
            destination_connection_id=conn_name_to_id[u["destination_connection_name"]],
            dlt_config=u.get("dlt_config", {}),
            actor_user_id=actor_user_id,
        )
        session.flush()
        created["uploads"].append(upload.id)

    # --- Phase 3: create pipelines ---
    for p in data.get("pipelines", []):
        command = DbtCommand.RUN
        if p.get("command"):
            command = DbtCommand(p["command"])
        pipeline = _pipeline_svc.create_pipeline(
            session,
            org_id,
            name=p["name"],
            description=p.get("description"),
            destination_connection_id=conn_name_to_id[p["destination_connection_name"]],
            command=command,
            full_refresh=p.get("full_refresh", False),
            models=p.get("models"),
            custom_selector=p.get("custom_selector"),
            actor_user_id=actor_user_id,
        )
        session.flush()
        created["pipelines"].append(pipeline.id)

    # --- Phase 4: create transformations ---
    for t in data.get("transformations", []):
        mat = Materialization.VIEW
        if t.get("materialization"):
            mat = Materialization(t["materialization"])
        dest_conn_id = None
        if t.get("destination_connection_name"):
            dest_conn_id = conn_name_to_id.get(t["destination_connection_name"])
        transformation = _transform_svc.create_transformation(
            session,
            org_id,
            name=t["name"],
            sql_body=t["sql_body"],
            materialization=mat,
            description=t.get("description"),
            schema_name=t.get("schema_name", "staging"),
            tests_config=t.get("tests_config"),
            destination_connection_id=dest_conn_id,
            tags=t.get("tags"),
            incremental_config=t.get("incremental_config"),
            actor_user_id=actor_user_id,
        )
        session.flush()
        created["transformations"].append(transformation.id)

    from datanika.services.dbt_project_import import apply_project_files

    apply_project_files(org_id, data)
    return created


@api_endpoint(required_scope=None)
def bulk_import(request, api_key, session):
    """POST /api/v1/import — create connections, uploads, pipelines,
    and transformations from a single JSON payload.

    Validates the entire payload first; if any errors are found, nothing
    is created (atomic). Uses the same JSON v2 format as AI_IMPORT_GUIDE.md.
    """
    data = _body_sync(request)

    # --- version check ---
    version = data.get("version")
    if version != 2:
        return _error(400, "version 2 is required")

    refusal = _import_scope_refusal(api_key, data)
    if refusal is not None:
        return refusal

    existing_conns = _get_conn_svc().list_connections(session, api_key.org_id)
    existing_conn_names: dict[str, int] = {c.name: c.id for c in existing_conns}

    errors = _validate_import_payload(data, existing_conn_names)
    if errors:
        return JSONResponse({"errors": errors}, status_code=400)

    created = _execute_validated_import(
        session, api_key.org_id, data, actor_user_id=api_key.user_id
    )
    # §9.8. One row for the call, after a successful execute. Validation
    # failures return above this and write nothing.
    _record_import(session, api_key, created)
    return JSONResponse({"created": created}, status_code=201)


@api_endpoint(required_scope=None)
def bulk_import_yaml(request, api_key, session):
    """POST /api/v1/pipelines/yaml — YAML-formatted alternative to /api/v1/import.

    Accepts the same ``version: 2`` schema as the JSON endpoint, just
    serialized as YAML (more hand-editable, CLI-friendly). Per E8 /
    SPEC §"ELT Optimizations": power-user entry for declarative
    pipeline configs.

    YAML parse errors return 400 with ``{"error": "YAML parse error: ..."}``.
    Schema validation errors return 400 with the same
    ``{"errors": [...]}`` shape as JSON import.

    Payload example:
      version: 2
      connections:
        - name: source_pg
          connection_type: postgres
          config: {host: localhost, port: 5432, user: ..., password: ..., database: ...}
      uploads:
        - name: orders_sync
          source_connection_name: source_pg
          destination_connection_name: dest_bq
          dlt_config:
            mode: single_table
            table: orders
            chunk_size: 10000
            backend: pyarrow
            filters:
              - {op: gt, column: created_at, value: "2024-01-01"}
            incremental:
              cursor_path: updated_at
              initial_value: "2024-01-01"
    """
    from datanika.services._yaml_import import YamlImportError, parse_yaml_import

    raw = _raw_body_sync(request)

    try:
        data = parse_yaml_import(raw)
    except YamlImportError as exc:
        return _error(400, str(exc))

    if data.get("version") != 2:
        return _error(400, "version 2 is required")

    refusal = _import_scope_refusal(api_key, data)
    if refusal is not None:
        return refusal

    existing_conns = _get_conn_svc().list_connections(session, api_key.org_id)
    existing_conn_names: dict[str, int] = {c.name: c.id for c in existing_conns}

    errors = _validate_import_payload(data, existing_conn_names)
    if errors:
        return JSONResponse({"errors": errors}, status_code=400)

    created = _execute_validated_import(
        session, api_key.org_id, data, actor_user_id=api_key.user_id
    )
    # §9.8. One row for the call, after a successful execute. Validation
    # failures return above this and write nothing.
    _record_import(session, api_key, created)
    return JSONResponse({"created": created}, status_code=201)


# ---------------------------------------------------------------------------
# Route table
# ---------------------------------------------------------------------------

api_v1_routes = [
    # Connections
    Route("/api/v1/connections", list_connections, methods=["GET"]),
    Route("/api/v1/connections/{id:int}", get_connection, methods=["GET"]),
    Route("/api/v1/connections", create_connection, methods=["POST"]),
    Route("/api/v1/connections/openapi/parse", parse_openapi, methods=["POST"]),
    Route("/api/v1/connections/{id:int}", update_connection, methods=["PUT"]),
    Route("/api/v1/connections/{id:int}", delete_connection, methods=["DELETE"]),
    Route("/api/v1/connections/{id:int}/test", test_connection, methods=["POST"]),
    Route(
        "/api/v1/connections/{id:int}/introspect",
        introspect_connection,
        methods=["POST"],
    ),
    Route(
        "/api/v1/connections/{id:int}/columns",
        list_connection_columns,
        methods=["POST"],
    ),
    Route(
        "/api/v1/connections/{id:int}/preview",
        preview_connection,
        methods=["POST"],
    ),
    Route(
        "/api/v1/connections/{id:int}/query",
        query_connection,
        methods=["POST"],
    ),
    # Uploads
    Route("/api/v1/uploads", list_uploads, methods=["GET"]),
    Route("/api/v1/uploads/{id:int}", get_upload, methods=["GET"]),
    Route("/api/v1/uploads", create_upload, methods=["POST"]),
    Route("/api/v1/uploads/{id:int}", update_upload, methods=["PUT"]),
    Route("/api/v1/uploads/{id:int}", delete_upload, methods=["DELETE"]),
    Route("/api/v1/uploads/{id:int}/run", trigger_upload, methods=["POST"]),
    # Pipelines
    Route("/api/v1/pipelines", list_pipelines, methods=["GET"]),
    Route("/api/v1/pipelines/{id:int}", get_pipeline, methods=["GET"]),
    Route("/api/v1/pipelines", create_pipeline, methods=["POST"]),
    Route("/api/v1/pipelines/{id:int}", update_pipeline, methods=["PUT"]),
    Route("/api/v1/pipelines/{id:int}", delete_pipeline, methods=["DELETE"]),
    Route("/api/v1/pipelines/{id:int}/run", trigger_pipeline, methods=["POST"]),
    # Transformations
    Route("/api/v1/transformations", list_transformations, methods=["GET"]),
    Route("/api/v1/transformations/{id:int}", get_transformation, methods=["GET"]),
    Route("/api/v1/transformations", create_transformation, methods=["POST"]),
    Route("/api/v1/transformations/{id:int}", update_transformation, methods=["PUT"]),
    Route("/api/v1/transformations/{id:int}", delete_transformation, methods=["DELETE"]),
    Route("/api/v1/transformations/{id:int}/run", trigger_transformation, methods=["POST"]),
    Route(
        "/api/v1/transformations/{id:int}/compile",
        compile_transformation_endpoint,
        methods=["POST"],
    ),
    Route(
        "/api/v1/transformations/{id:int}/preview",
        preview_transformation_endpoint,
        methods=["POST"],
    ),
    # Schedules
    Route("/api/v1/schedules", list_schedules, methods=["GET"]),
    Route("/api/v1/schedules/{id:int}", get_schedule, methods=["GET"]),
    Route("/api/v1/schedules", create_schedule, methods=["POST"]),
    Route("/api/v1/schedules/{id:int}", update_schedule, methods=["PUT"]),
    Route("/api/v1/schedules/{id:int}", delete_schedule, methods=["DELETE"]),
    # Runs
    Route("/api/v1/runs", list_runs, methods=["GET"]),
    Route("/api/v1/runs/{id:int}", get_run, methods=["GET"]),
    Route("/api/v1/runs/{id:int}/logs", get_run_logs, methods=["GET"]),
    Route("/api/v1/runs/{id:int}/cancel", cancel_run, methods=["POST"]),
    # Catalog
    Route("/api/v1/catalog", list_catalog_entries, methods=["GET"]),
    Route("/api/v1/catalog/{id:int}", get_catalog_entry, methods=["GET"]),
    # In-app notifications
    Route("/api/v1/notifications", list_in_app_notifications, methods=["GET"]),
    Route("/api/v1/notifications/unread-count", get_unread_count, methods=["GET"]),
    Route("/api/v1/notifications/{id:int}/read", mark_notification_read, methods=["PATCH"]),
    Route("/api/v1/notifications/read-all", mark_all_notifications_read, methods=["POST"]),
    Route("/api/v1/notifications/{id:int}", dismiss_notification, methods=["DELETE"]),
    # Bulk import
    Route("/api/v1/import", bulk_import, methods=["POST"]),
    # YAML pipeline config (E8) — same schema as JSON import, YAML serialization
    Route("/api/v1/pipelines/yaml", bulk_import_yaml, methods=["POST"]),
    # Notification channels
    Route("/api/v1/notifications/channels", list_notification_channels, methods=["GET"]),
    Route("/api/v1/notifications/channels/{id:int}", get_notification_channel, methods=["GET"]),
    Route("/api/v1/notifications/channels", create_notification_channel, methods=["POST"]),
    Route("/api/v1/notifications/channels/{id:int}", update_notification_channel, methods=["PUT"]),
    Route(
        "/api/v1/notifications/channels/{id:int}",
        delete_notification_channel,
        methods=["DELETE"],
    ),
]
