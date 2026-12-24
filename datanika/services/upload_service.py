"""Upload management service — CRUD with dlt_config validation."""

from datetime import UTC, datetime
from functools import partial

from sqlalchemy import select
from sqlalchemy.orm import Session

from datanika.errors import UserFacingError
from datanika.models.upload import Upload, UploadStatus
from datanika.models.user import MemberRole
from datanika.services.authorization import assert_org_role
from datanika.services.connection_service import DESTINATION_TYPES, ConnectionService
from datanika.services.incremental_identity import refuses_incremental
from datanika.services.naming import to_snake_case, validate_name

VALID_WRITE_DISPOSITIONS = {"append", "replace", "merge"}
# dlt also ships ``cdc``. A merge load does not accept it (core#1728).
VALID_MERGE_STRATEGIES = {"delete-insert", "scd2", "upsert", "insert-only"}
VALID_MODES = {"single_table", "full_database"}
VALID_ROW_ORDERS = {"asc", "desc"}
VALID_SCHEMA_CONTRACT_ENTITIES = {"tables", "columns", "data_type"}
VALID_SCHEMA_CONTRACT_VALUES = {"evolve", "freeze", "discard_value", "discard_row"}
VALID_FILTER_OPS = {"eq", "ne", "gt", "gte", "lt", "lte", "in", "not_in"}
INTERNAL_CONFIG_KEYS = {
    "mode",
    "table",
    "source_schema",
    "table_names",
    "incremental",
    "batch_size",
    "filters",
    "merge_config",
}

validate_upload_name = partial(validate_name, entity_label="Upload")
to_dataset_name = to_snake_case


def _explicit_merge_strategy(dlt_config: dict) -> str | None:
    """The chosen strategy, or ``None`` when the load stays delete-insert.

    A missing value and a blank value are the same choice: dlt's string
    ``merge`` already delete-inserts.
    """
    if "merge_strategy" not in dlt_config:
        return None
    strategy = dlt_config["merge_strategy"]
    if strategy is None or strategy == "":
        return None
    allowed = sorted(VALID_MERGE_STRATEGIES)
    if not isinstance(strategy, str) or strategy not in VALID_MERGE_STRATEGIES:
        raise UploadConfigError(f"merge_strategy must be one of {allowed}, got {strategy!r}")
    return strategy


def _key_present(value) -> bool:
    if isinstance(value, str):
        return bool(value.strip())
    if isinstance(value, list):
        return bool(value) and all(isinstance(item, str) and item.strip() for item in value)
    return False


def _require_merge_keys(cfg: dict, strategy: str | None, *, missing_primary_key: str) -> None:
    """Keys a merge load is allowed to carry.

    ``upsert`` and ``insert-only`` match on ``primary_key`` only. ``scd2`` may
    name the row with ``merge_key`` and no primary key. Delete-insert keeps the
    message the form already shows.
    """
    if strategy in {"upsert", "insert-only"}:
        if "merge_key" in cfg:
            raise UploadConfigError(f"merge_strategy '{strategy}' does not accept 'merge_key'")
        if not _key_present(cfg.get("primary_key")):
            raise UploadConfigError(f"merge_strategy '{strategy}' requires a 'primary_key' field")
        return
    if strategy == "scd2":
        has_primary = _key_present(cfg.get("primary_key"))
        has_merge = _key_present(cfg.get("merge_key"))
        if not has_primary and not has_merge:
            raise UploadConfigError(
                "merge_strategy 'scd2' requires a 'primary_key' or a 'merge_key'"
            )
        return
    if "primary_key" not in cfg:
        raise UploadConfigError(missing_primary_key)


class UploadConfigError(UserFacingError):
    """Raised when upload dlt_config fails validation."""


class UploadService:
    def __init__(self, connection_service: ConnectionService):
        self._conn_svc = connection_service

    def create_upload(
        self,
        session: Session,
        org_id: int,
        name: str,
        description: str | None,
        source_connection_id: int,
        destination_connection_id: int,
        dlt_config: dict,
        *,
        actor_user_id: int,
    ) -> Upload:
        # core#681 / SPEC_SERVICE_AUTHORIZATION §1: editor for the ordinary lifecycle.
        assert_org_role(
            session,
            org_id,
            actor_user_id,
            required=MemberRole.EDITOR,
            operation="create_upload",
        )
        validate_upload_name(name)

        # Validate source connection exists
        src = self._conn_svc.get_connection(session, org_id, source_connection_id)
        if src is None:
            raise UserFacingError(f"Invalid source connection {source_connection_id}: must exist")

        # Validate destination connection exists
        dst = self._conn_svc.get_connection(session, org_id, destination_connection_id)
        if dst is None:
            raise UserFacingError(
                f"Invalid destination connection {destination_connection_id}: must exist"
            )
        # core#862 / core#865. Existing is not enough — the connection has to be
        # something dlt can build a destination factory for. `mysql` and
        # `sqlite` were advertised here for the life of the constant and never
        # worked: `build_destination` does an unconditional
        # `getattr(dlt.destinations, type)` and dlt has neither attribute, so
        # the upload failed with a bare AttributeError inside a Celery task,
        # after the run row and the quota charge already existed. Refused at
        # save time so the user learns while they are still looking at the form,
        # and refused HERE because `POST /api/v1/uploads` never sees the picker.
        if dst.connection_type.value not in DESTINATION_TYPES:
            raise UserFacingError(
                f"Connection {destination_connection_id} is a "
                f"{dst.connection_type.value} connection, which Datanika can read "
                "from but cannot load into"
            )

        self.validate_upload_config(dlt_config)
        self._refuse_a_cursor_that_would_not_advance(src.connection_type.value, dlt_config)

        upload = Upload(
            org_id=org_id,
            name=name,
            description=description,
            source_connection_id=source_connection_id,
            destination_connection_id=destination_connection_id,
            dlt_config=dlt_config,
            status=UploadStatus.DRAFT,
        )
        session.add(upload)
        session.flush()
        return upload

    def get_upload(self, session: Session, org_id: int, upload_id: int) -> Upload | None:
        stmt = select(Upload).where(
            Upload.id == upload_id,
            Upload.org_id == org_id,
            Upload.deleted_at.is_(None),
        )
        return session.execute(stmt).scalar_one_or_none()

    def list_uploads(self, session: Session, org_id: int) -> list[Upload]:
        stmt = (
            select(Upload)
            .where(Upload.org_id == org_id, Upload.deleted_at.is_(None))
            .order_by(Upload.created_at.desc())
        )
        return list(session.execute(stmt).scalars().all())

    def update_upload(
        self, session: Session, org_id: int, upload_id: int, *, actor_user_id: int, **kwargs
    ) -> Upload | None:
        upload = self.get_upload(session, org_id, upload_id)
        if upload is None:
            return None
        # §7.3: after the org-scoped lookup, before the mutation.
        assert_org_role(
            session,
            org_id,
            actor_user_id,
            required=MemberRole.EDITOR,
            operation="update_upload",
        )

        if "dlt_config" in kwargs:
            incoming = dict(kwargs["dlt_config"] or {})
            previous = upload.dlt_config or {}
            # The structured form never writes table_name. A save that omitted
            # it would drop the table a CSV replacement must keep (core#1796).
            if "table_name" not in incoming and previous.get("table_name"):
                incoming["table_name"] = previous["table_name"]
            self.validate_upload_config(incoming)
            source = self._conn_svc.get_connection(session, org_id, upload.source_connection_id)
            if source is not None:
                self._refuse_a_cursor_that_would_not_advance(source.connection_type.value, incoming)
            upload.dlt_config = incoming
        if "name" in kwargs:
            validate_upload_name(kwargs["name"])
            upload.name = kwargs["name"]
        if "description" in kwargs:
            upload.description = kwargs["description"]
        if "status" in kwargs:
            upload.status = kwargs["status"]

        session.flush()
        return upload

    def delete_upload(
        self, session: Session, org_id: int, upload_id: int, *, actor_user_id: int
    ) -> bool:
        upload = self.get_upload(session, org_id, upload_id)
        if upload is None:
            return False
        # §7.3: after the org-scoped lookup, before the mutation.
        assert_org_role(
            session,
            org_id,
            actor_user_id,
            required=MemberRole.ADMIN,
            operation="delete_upload",
        )
        upload.deleted_at = datetime.now(UTC)
        session.flush()
        return True

    @staticmethod
    def _refuse_a_cursor_that_would_not_advance(source_type: str, dlt_config) -> None:
        """core#1404, ``SPEC_INCREMENTAL_UPLOADS`` §2.5: resume a cursor, or refuse it at save.

        A cursor resumes only on the single-table SQL path. MongoDB applied it as a fixed filter
        and every other source ignored it, so saving one there made an upload call itself
        incremental while reading the same rows on every run. Refused here because the form, the
        REST API, the MCP tools and the YAML import all save through this service.
        """
        if not isinstance(dlt_config, dict):
            return
        reason = refuses_incremental(source_type, dlt_config)
        if reason is not None:
            raise UploadConfigError(reason)

    @staticmethod
    def validate_upload_config(dlt_config) -> None:
        if not isinstance(dlt_config, dict):
            raise UploadConfigError("dlt_config must be a dict")

        if not dlt_config:
            return  # empty config is valid

        disposition = dlt_config.get("write_disposition")
        if disposition is not None and disposition not in VALID_WRITE_DISPOSITIONS:
            raise UploadConfigError(
                f"write_disposition must be one of {VALID_WRITE_DISPOSITIONS}, got '{disposition}'"
            )
        strategy = _explicit_merge_strategy(dlt_config)
        if strategy is not None and disposition != "merge":
            raise UploadConfigError("merge_strategy requires write_disposition 'merge'")

        # -- mode validation --
        mode = dlt_config.get("mode", "full_database")
        if mode not in VALID_MODES:
            raise UploadConfigError(f"mode must be one of {VALID_MODES}, got '{mode}'")

        if mode == "single_table":
            if "table" not in dlt_config:
                raise UploadConfigError("single_table mode requires a 'table' field")
            if "table_names" in dlt_config:
                raise UploadConfigError("single_table mode does not accept 'table_names'")
            if "merge_config" in dlt_config:
                raise UploadConfigError("single_table mode does not accept 'merge_config'")
            if disposition == "merge":
                _require_merge_keys(
                    dlt_config,
                    strategy,
                    missing_primary_key="write_disposition 'merge' requires a 'primary_key' field",
                )
            incremental = dlt_config.get("incremental")
            if incremental is not None:
                if not isinstance(incremental, dict) or "cursor_path" not in incremental:
                    raise UploadConfigError("incremental requires a 'cursor_path' field")
                row_order = incremental.get("row_order")
                if row_order is not None and row_order not in VALID_ROW_ORDERS:
                    raise UploadConfigError(
                        f"row_order must be one of {VALID_ROW_ORDERS}, got '{row_order}'"
                    )
        else:  # full_database
            if "table" in dlt_config:
                raise UploadConfigError("full_database mode does not accept 'table'")
            if "incremental" in dlt_config:
                raise UploadConfigError("full_database mode does not accept 'incremental'")
            table_names = dlt_config.get("table_names")
            if table_names is not None and not isinstance(table_names, list):
                raise UploadConfigError("table_names must be a list")
            if disposition == "merge":
                if "merge_config" not in dlt_config:
                    raise UploadConfigError("full_database merge requires 'merge_config'")
                merge_config = dlt_config["merge_config"]
                if not isinstance(merge_config, dict):
                    raise UploadConfigError("merge_config must be a dict")
                for table_name, table_cfg in merge_config.items():
                    if not isinstance(table_cfg, dict):
                        raise UploadConfigError(f"merge_config entry '{table_name}' must be a dict")
                    _require_merge_keys(
                        table_cfg,
                        strategy,
                        missing_primary_key=(
                            f"merge_config entry '{table_name}' requires 'primary_key'"
                        ),
                    )
                    if "primary_key" in table_cfg:
                        pk = table_cfg["primary_key"]
                        if not isinstance(pk, (str, list)):
                            raise UploadConfigError(
                                f"merge_config entry '{table_name}': "
                                "primary_key must be a string or list"
                            )
                    if "merge_key" in table_cfg:
                        merge_key = table_cfg["merge_key"]
                        if not isinstance(merge_key, (str, list)):
                            raise UploadConfigError(
                                f"merge_config entry '{table_name}': "
                                "merge_key must be a string or list"
                            )

        # -- batch_size --
        batch_size = dlt_config.get("batch_size")
        if batch_size is not None and (not isinstance(batch_size, int) or batch_size <= 0):
            raise UploadConfigError("batch_size must be a positive integer")

        # -- source_schema --
        source_schema = dlt_config.get("source_schema")
        if source_schema is not None and not isinstance(source_schema, str):
            raise UploadConfigError("source_schema must be a string")

        # -- schema_contract --
        schema_contract = dlt_config.get("schema_contract")
        if schema_contract is not None:
            if not isinstance(schema_contract, dict):
                raise UploadConfigError("schema_contract must be a dict")
            for entity, value in schema_contract.items():
                if entity not in VALID_SCHEMA_CONTRACT_ENTITIES:
                    raise UploadConfigError(
                        f"schema_contract key '{entity}' not in {VALID_SCHEMA_CONTRACT_ENTITIES}"
                    )
                if value not in VALID_SCHEMA_CONTRACT_VALUES:
                    raise UploadConfigError(
                        f"schema_contract value '{value}' not in {VALID_SCHEMA_CONTRACT_VALUES}"
                    )

        # -- filters --
        filters = dlt_config.get("filters")
        if filters is not None:
            if not isinstance(filters, list):
                raise UploadConfigError("filters must be a list")
            for f in filters:
                if not isinstance(f, dict):
                    raise UploadConfigError("Each filter must be a dict")
                for required in ("column", "op", "value"):
                    if required not in f:
                        raise UploadConfigError(f"Each filter requires '{required}'")
                if f["op"] not in VALID_FILTER_OPS:
                    raise UploadConfigError(
                        f"Filter op must be one of {VALID_FILTER_OPS}, got '{f['op']}'"
                    )
