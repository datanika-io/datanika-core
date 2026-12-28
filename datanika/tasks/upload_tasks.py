"""Upload execution Celery tasks."""

import logging
import os
import traceback
from pathlib import Path, PurePosixPath

import pandas as pd
from sqlalchemy import create_engine, inspect, or_, select, text
from sqlalchemy.orm import Session

from datanika.errors import UserFacingError
from datanika.models.catalog_entry import CatalogEntry, CatalogEntryType
from datanika.models.connection import Connection, ConnectionType
from datanika.models.dependency import NodeType
from datanika.models.run import CatalogSyncVerdict, RunStatus
from datanika.models.upload import Upload, UploadMode, UploadStatus
from datanika.services.catalog_service import (
    CLICKHOUSE_DATASET_TABLE_SEPARATOR,
    CatalogService,
    dbt_sources_for_entries,
)
from datanika.services.connection_service import _build_sa_url, get_org_connection
from datanika.services.dbt_project import DbtProjectService
from datanika.services.dlt_runner import (
    SAAS_PAGINATION_EXEMPT,
    DltRunnerService,
    destination_dataset_name,
)
from datanika.services.encryption import EncryptionService
from datanika.services.execution_service import (
    ExecutionService,
    get_org_run,
    hold_run_secrets,
    release_run_secrets,
)
from datanika.services.file_formats import FILE_EXTENSIONS_BY_TYPE
from datanika.services.incremental_identity import (
    has_resumable_cursor,
    incremental_pipeline_name,
)
from datanika.services.naming import to_snake_case
from datanika.services.upload_service import to_dataset_name
from datanika.services.write_disposition import (
    FULL_FETCH_WRITE_DISPOSITION,
    is_serialized_form_default,
)
from datanika.tasks.celery_app import celery_app

logger = logging.getLogger(__name__)
execution_service = ExecutionService()

# dlt's local lister is Python's ``glob``. These three are syntax there, so an
# uploaded name is not a pattern for itself: ``events[a].jsonl`` matches
# ``eventsa.jsonl`` and not the file that was uploaded (core#1615).
_GLOB_LITERAL = str.maketrans({"*": "[*]", "?": "[?]", "[": "[[]"})


def _literal_file_glob(filename: str) -> str:
    """A glob that matches this filename and no other name."""
    return PurePosixPath(filename).name.translate(_GLOB_LITERAL)


_DLT_INTERNAL_COLUMN_PREFIX = "_dlt"


def _dlt_identifier(name: str) -> str:
    from dlt.common.normalizers.naming.snake_case import NamingConvention

    return NamingConvention().normalize_identifier(name)


def _loader_table_name(
    catalog_name: str,
    destination_type: ConnectionType | None = None,
    dataset_name: str | None = None,
) -> str:
    """dlt table name for a catalogued destination table.

    ClickHouse catalogues ``<dataset>___<table>`` because that is the name
    queries use (core#1397). The loader and column drop need the unprefixed
    name dlt was given.
    """
    name = str(catalog_name)
    if destination_type == ConnectionType.CLICKHOUSE and dataset_name:
        prefix = f"{dataset_name}{CLICKHOUSE_DATASET_TABLE_SEPARATOR}"
        if name.startswith(prefix):
            return name[len(prefix) :]
    return name


def _catalog_name_matches_loader_table(
    catalog_name: str,
    loader_table: str,
    destination_type: ConnectionType,
    dataset_name: str,
) -> bool:
    loader = _dlt_identifier(loader_table)
    raw_catalog = _loader_table_name(catalog_name, destination_type, dataset_name)
    catalog_loader = _dlt_identifier(raw_catalog)
    if catalog_loader == loader:
        return True
    # Nested JSON / JSONL / Parquet loads write child tables named
    # ``<parent>__<path>``. dlt identifier normalization collapses ``__`` to
    # ``_``, so the child check uses the destination name, not the normalized one.
    return raw_catalog.lower().startswith(f"{loader}__")


def _previous_upload_table(
    session: Session,
    org_id: int,
    upload_id: int,
    *,
    destination_type: ConnectionType | None = None,
    dataset_name: str | None = None,
) -> str | None:
    """The one table this upload already catalogued, if it has exactly one."""
    rows = session.scalars(
        select(CatalogEntry.table_name).where(
            CatalogEntry.org_id == org_id,
            CatalogEntry.origin_type == NodeType.UPLOAD,
            CatalogEntry.origin_id == upload_id,
            CatalogEntry.entry_type == CatalogEntryType.SOURCE_TABLE,
            CatalogEntry.deleted_at.is_(None),
        )
    ).all()
    names = sorted(
        {_loader_table_name(str(name), destination_type, dataset_name) for name in rows if name}
    )
    parents = [name for name in names if "__" not in name and not name.startswith("_dlt")]
    if len(parents) == 1:
        return parents[0]
    if len(names) == 1:
        return names[0]
    return None


def resolve_uploaded_file_table_name(
    *,
    configured_table_name: str | None,
    original_name: str,
    previous_table_name: str | None,
) -> str | None:
    """Table an uploaded file writes to.

    An explicit ``table_name`` wins. A replacement keeps the table this
    upload already landed, so a new filename does not leave the model's
    source behind (core#1796). Otherwise the file stem names the table
    (core#492). The destination schema is not searched: another upload
    can share it.
    """
    if configured_table_name:
        return _dlt_identifier(str(configured_table_name))
    if previous_table_name:
        return str(previous_table_name)
    stem = PurePosixPath(original_name).stem
    return _dlt_identifier(stem) if stem else None


def _csv_header_columns(
    extracted_dir: str,
    original_name: str,
    *,
    delimiter: str = ",",
    encoding: str = "utf-8-sig",
) -> list[str]:
    path = Path(extracted_dir) / Path(original_name).name
    # Same reader as the loader: pandas accepts a multi-character separator,
    # which ``csv.reader`` rejects after the rows have already landed.
    frame = pd.read_csv(path, sep=delimiter, encoding=encoding, nrows=0)
    return [_dlt_identifier(str(name).strip()) for name in frame.columns if str(name).strip()]


def drop_replaced_file_columns(
    destination_config: dict,
    destination_type,
    schema: str,
    table: str,
    incoming_columns: list[str],
) -> list[str]:
    """Drop destination columns the replacement file no longer has.

    dlt ``replace`` adds the new column and leaves the old one filled with
    NULL, so ``sum(old)`` still succeeds. Dropping the missing column makes
    the old model fail instead (core#1796).
    """
    incoming = {_dlt_identifier(name) for name in incoming_columns}
    engine = create_engine(_build_sa_url(destination_config, destination_type))
    dropped: list[str] = []
    try:
        inspector = inspect(engine)
        existing = [col["name"] for col in inspector.get_columns(table, schema=schema)]
        preparer = engine.dialect.identifier_preparer
        qualified = (
            f"{preparer.quote_schema(schema)}.{preparer.quote(table)}"
            if schema
            else preparer.quote(table)
        )
        with engine.begin() as conn:
            for column in existing:
                if column.lower().startswith(_DLT_INTERNAL_COLUMN_PREFIX):
                    continue
                if _dlt_identifier(column) in incoming:
                    continue
                conn.execute(text(f"ALTER TABLE {qualified} DROP COLUMN {preparer.quote(column)}"))
                dropped.append(column)
    finally:
        engine.dispose()
    return dropped


def csv_upload_replaces_table(dlt_config: dict) -> bool:
    """Whether this CSV load replaces the destination table.

    File sources hide Write Disposition. The loader uses replace unless raw
    JSON or the API stored an explicit append or merge (core#1336). A
    ``merge_config`` on the default full-database mode makes the loader merge
    or append instead, even when the stored disposition is missing or replace.
    Dropping columns the new file omitted is only correct after a replace
    (core#1817).
    """
    if (
        dlt_config.get("merge_config")
        and dlt_config.get("mode", "full_database") == "full_database"
    ):
        return False
    if is_serialized_form_default(dlt_config):
        return True
    stored = dlt_config.get("write_disposition")
    return stored in (None, "", FULL_FETCH_WRITE_DISPOSITION)


def csv_drop_schema_and_table(
    destination_type,
    destination_config: dict,
    dataset_name: str,
    table_name: str,
) -> tuple[str, str]:
    """Schema and table the CSV column drop must inspect.

    ClickHouse has no schema level for a dlt dataset. The load lands in the
    connection database as ``<dataset>___<table>`` (core#1818). Other
    destinations keep the dataset as schema and the loader table name.
    """
    if destination_type == ConnectionType.CLICKHOUSE:
        schema = destination_config.get("database") or "default"
        table = f"{dataset_name}{CLICKHOUSE_DATASET_TABLE_SEPARATOR}{table_name}"
        return schema, table
    return dataset_name, table_name


def file_glob_for_uploaded_file(
    original_name: str, source_type: str, configured_glob: str | None
) -> str | None:
    """Pattern for one extracted upload, or None to leave the runner default.

    An explicit pattern is the user's and wins. Otherwise the pattern is this
    file's own name when its extension is one this connection reads. A single
    glob cannot be built from ``FILE_EXTENSIONS_BY_TYPE``: a glob is one pattern
    and a type has several extensions.
    """
    if configured_glob:
        return configured_glob
    extension = PurePosixPath(original_name).suffix.lower()
    if extension not in FILE_EXTENSIONS_BY_TYPE.get(source_type, ()):
        return None
    return _literal_file_glob(original_name)


def _extract_bytes_from_load_info(load_info) -> int | None:
    """Extract total bytes written from dlt LoadInfo per spec §5.5.

    Walks load_info.load_packages[*].completed_jobs[*].job_file_info and
    sums file_size. This is post-normalization bytes — captures JSON
    amplification honestly.
    """
    import contextlib
    import os

    if load_info is None:
        return None
    total = 0
    try:
        for pkg in load_info.load_packages:
            for job in pkg.jobs.get("completed_jobs", []):
                file_info = getattr(job, "file_path", None)
                if file_info:
                    with contextlib.suppress(OSError):
                        total += os.path.getsize(file_info)
    except Exception:
        logger.debug("Could not extract bytes from LoadInfo", exc_info=True)
        return None
    return total if total > 0 else None


def _sync_catalog_after_upload(
    session: Session,
    org_id: int,
    upload: Upload,
    dst_conn: Connection,
    dst_config: dict,
    dataset_name: str,
) -> int:
    """Sync catalog entries and write source YML after a successful upload run."""
    catalog_svc = CatalogService()
    sa_url = _build_sa_url(dst_config, dst_conn.connection_type)

    if dst_conn.connection_type == ConnectionType.CLICKHOUSE:
        # core#1397. ClickHouse has no schema level for dlt to write a dataset into: the tables
        # are `<dataset>___<table>` in the connection's database. Asking for a schema named after
        # the dataset asks for a database that does not exist, so they are found by prefix and
        # catalogued under the name that queries them.
        schema_name = dst_config.get("database") or "default"
        tables = catalog_svc.introspect_clickhouse_dataset(
            sa_url, database=schema_name, dataset_name=dataset_name
        )
    else:
        schema_name = dataset_name
        tables = catalog_svc.introspect_tables(sa_url, schema_name=dataset_name)

    # A shared BigQuery / Snowflake / Databricks dataset holds every upload's
    # tables. Cataloguing the whole schema reassigns origin_id to whoever ran
    # last, and a later CSV replacement then misses its previous table.
    config = upload.dlt_config or {}
    written = config.get("table_name")
    if not written and config.get("table") and config.get("mode") != "full_database":
        written = config.get("table")
    if written:
        tables = [
            tbl
            for tbl in tables
            if _catalog_name_matches_loader_table(
                tbl["table_name"],
                str(written),
                dst_conn.connection_type,
                dataset_name,
            )
        ]
    live_upload_ids = set(
        session.scalars(
            select(Upload.id).where(
                Upload.org_id == org_id,
                Upload.deleted_at.is_(None),
            )
        )
    )
    owned_elsewhere = set()
    for entry in session.scalars(
        select(CatalogEntry).where(
            CatalogEntry.org_id == org_id,
            CatalogEntry.dataset_name == dataset_name,
            CatalogEntry.schema_name == schema_name,
            or_(
                CatalogEntry.connection_id == dst_conn.id,
                CatalogEntry.connection_id.is_(None),
            ),
            CatalogEntry.entry_type == CatalogEntryType.SOURCE_TABLE,
            CatalogEntry.deleted_at.is_(None),
            CatalogEntry.origin_id != upload.id,
        )
    ):
        if entry.origin_type == NodeType.UPLOAD and entry.origin_id not in live_upload_ids:
            continue
        if entry.connection_id is None:
            owner = session.execute(
                select(Upload).where(Upload.id == entry.origin_id, Upload.org_id == org_id)
            ).scalar_one_or_none()
            if owner is not None and owner.destination_connection_id != dst_conn.id:
                continue
        owned_elsewhere.add(entry.table_name)
    tables = [tbl for tbl in tables if tbl["table_name"] not in owned_elsewhere]

    for tbl in tables:
        catalog_svc.upsert_entry(
            session,
            org_id,
            entry_type=CatalogEntryType.SOURCE_TABLE,
            origin_type=NodeType.UPLOAD,
            origin_id=upload.id,
            table_name=tbl["table_name"],
            schema_name=schema_name,
            dataset_name=dataset_name,
            columns=tbl["columns"],
            connection_id=dst_conn.id,
        )

    # Build source YML for the entire connection (all datasets)
    all_entries = catalog_svc.get_entries_by_connection(session, org_id, dst_conn.id)
    sources = dbt_sources_for_entries(all_entries)

    from datanika.config import settings

    dbt_svc = DbtProjectService(settings.dbt_projects_dir)
    dbt_svc.ensure_project(org_id)
    conn_name_snake = to_snake_case(dst_conn.name)
    dbt_svc.write_source_yml_for_connection(org_id, conn_name_snake, sources)
    return len(tables)


def run_upload(
    run_id: int,
    org_id: int,
    session: Session | None = None,
    encryption: EncryptionService | None = None,
) -> None:
    """Execute a dlt upload.

    When called from Celery, ``session`` and ``encryption`` are created
    internally.  Tests pass them directly — in that case, the caller
    manages transaction boundaries (no commit/rollback here).
    """
    own_session = session is None
    if own_session:
        from datanika.db import get_sync_session

        session = get_sync_session()

    held_secrets = None
    beating = None
    try:
        # core#657 §7 2a, the pre-flight checkpoint — before the quota gate, so a run the user
        # cancelled while it was queued consults nothing, starts nothing and marks nothing ERROR.
        if execution_service.skip_if_cancelled(session, org_id, run_id):
            if own_session:
                session.commit()
            return

        # core#1764. A redelivery is not pending. Return before the quota gate and
        # before the upload is loaded, so a refusal cannot fail the run that is
        # already working and a missing upload row is not an error on this path.
        # A cancel that landed before the engine still records that fact.
        from datanika.tasks.delivery import leave_without_starting

        run = get_org_run(session, org_id, run_id)
        if run is None or run.status != RunStatus.PENDING:
            leave_without_starting(session, org_id, run_id, run, own_session=own_session)
            return

        upload = session.execute(
            select(Upload).where(Upload.id == run.target_id, Upload.org_id == org_id)
        ).scalar_one()

        src_conn = get_org_connection(session, org_id, upload.source_connection_id)
        dst_conn = get_org_connection(session, org_id, upload.destination_connection_id)
        if src_conn is None or dst_conn is None:
            raise UserFacingError(
                f"Upload {upload.id} references a connection that is not available to org {org_id}"
            )

        # core#1404 §2.4. An incremental upload's runs share one cursor, so a run starts only when
        # no other run of the upload is running, and a refused run says which one is. It is
        # recorded as FAILED without touching the upload's own status: the run in progress is
        # healthy, and the upload is not in error. The claim is the same pending-only update
        # as every other run (core#1764): a redelivery does not proceed and does not fail.
        if upload.mode != UploadMode.ELT and has_resumable_cursor(
            src_conn.connection_type.value, upload.dlt_config or {}
        ):
            claim = execution_service.start_exclusive_upload_run(session, org_id, run_id, upload.id)
            if claim.busy_run_id is not None:
                refusal = (
                    f"Another run of this upload is in progress: run {claim.busy_run_id}. "
                    "This run did not start, so nothing was read or loaded. If that run is "
                    "not actually running, cancel it and run the upload again."
                )
                execution_service.fail_run(
                    session, org_id, run_id, error_message=refusal, logs=refusal
                )
                if own_session:
                    session.commit()
                return
            if not claim.proceed:
                leave_without_starting(session, org_id, run_id, run, own_session=own_session)
                return
        else:
            started = execution_service.start_run(session, org_id, run_id)
            if started is None or started.status != RunStatus.RUNNING:
                leave_without_starting(session, org_id, run_id, started, own_session=own_session)
                return

        # Quota only after this delivery owns the claim. A second delivery whose
        # gate would refuse must not fail the run the first worker is using.
        from datanika.hooks import emit

        emit("run.before_execute", session=session, org_id=org_id, predicted_runs=1)
        if own_session:
            session.commit()

        # core#1764. The claim just wrote heartbeat_at. Decrypt, archive
        # extraction and the engine all sit under the same tick, or a long
        # setup looks like a dead worker.
        from datanika.tasks.run_heartbeat import heartbeat_while_working

        beating = heartbeat_while_working(org_id, run_id)
        beating.__enter__()

        if encryption is None:
            from datanika.config import settings

            encryption = EncryptionService(settings.credential_encryption_key)
        src_config = encryption.decrypt(src_conn.config_encrypted)
        dst_config = encryption.decrypt(dst_conn.config_encrypted)
        # core#1460: from here on, nothing this run stores carries either connection's secrets.
        held_secrets = hold_run_secrets(src_config, dst_config)

        bytes_processed = None  # filled by either ETL or ELT path

        # core#657 §7 2a, immediately before the engine: a cancel that landed after the start.
        if execution_service.skip_if_cancelled(session, org_id, run_id):
            if own_session:
                session.commit()
            return

        if upload.mode == UploadMode.ELT:
            # V2 P3 — ELT path: stream source → Arrow → raw schema
            from datanika.services.elt_runner import stream_to_raw
            from datanika.services.ir.schema import IR

            ir = IR.from_dict(upload.dlt_config.get("ir") or upload.dlt_config)
            stats = stream_to_raw(
                ir=ir,
                run_id=run_id,
                source_config=src_config,
                destination_config=dst_config,
                source_type=src_conn.connection_type.value,
                destination_type=dst_conn.connection_type.value,
                cancel_check=lambda: execution_service.is_cancelled_now(session, org_id, run_id),
            )
            rows = stats.rows
            bytes_processed = stats.bytes_out
            logs = (
                f"ELT stream complete: {stats.rows} rows, "
                f"{stats.bytes_out} bytes out, {stats.batches} batches, "
                f"{stats.duration_ms}ms"
            )
            dataset_name = ir.target.raw_schema
        else:
            # ETL path (existing behaviour)
            # Extract uploaded file if present (for csv/json/parquet)
            uploaded_file_id = src_config.get("uploaded_file_id") or upload.dlt_config.get(
                "uploaded_file_id"
            )
            extracted_dir = None
            uploaded_file = None
            dlt_config = dict(upload.dlt_config)

            if uploaded_file_id:
                from datanika.config import settings as app_settings
                from datanika.services.file_upload_service import (
                    FileUploadService,
                    get_org_uploaded_file,
                )

                file_svc = FileUploadService(app_settings.file_uploads_dir)
                # #732: the record names an archive path this task extracts
                # and reads, so a cross-org id reads another tenant's
                # uploaded data. The bare lookup also ignored `deleted_at`,
                # whose archive `cleanup_orphaned_archives` may have removed.
                uploaded_file = get_org_uploaded_file(session, upload.org_id, uploaded_file_id)
                if uploaded_file:
                    extracted_dir = file_svc.extract_for_dlt(uploaded_file)
                    dlt_config["bucket_url"] = extracted_dir
                    # The connector default (``*.json``) does not match ``.jsonl``.
                    # The extract dir is keyed by content hash and is not cleared,
                    # so the pattern is this file's name, not ``*`` (core#1615).
                    chosen = file_glob_for_uploaded_file(
                        uploaded_file.original_name,
                        src_conn.connection_type.value,
                        dlt_config.get("file_glob"),
                    )
                    if chosen:
                        dlt_config["file_glob"] = chosen
                    # Name the table after the file the user uploaded. This is
                    # the only layer that knows the original name — the runner
                    # sees a hash-named extract dir and a `*.csv` glob, so
                    # without this the advertised onboarding run lands in a
                    # table called `csv` (core#492). A later replacement keeps
                    # that table: a new filename must not leave the model's
                    # source behind (core#1796). The reuse itself waits until
                    # the destination schema is known, below.
                    if not dlt_config.get("table_name"):
                        stem = PurePosixPath(uploaded_file.original_name).stem
                        if stem:
                            dlt_config["table_name"] = stem

            try:
                from datanika.config import settings as app_cfg

                pipelines_dir = app_cfg.dlt_pipelines_dir
                # Where the rows land (core#610).
                #
                # The destination connection's own `dataset` (BigQuery) /
                # `schema` (Databricks, Snowflake) wins. The form marks that
                # field **required** and the user filled it in; promoting the
                # *upload name* into a physical location instead — which is all
                # this line used to do — ignored them silently and scattered one
                # dataset per pipeline across a warehouse they meant to be one
                # tidy `raw_data`.
                #
                # The upload name stays the fallback, and for postgres / mysql /
                # duckdb it is still the only name available: those destinations
                # have no such field on the connection.
                #
                # ⚠️ ONE variable, used for the run *and* for the catalog sync
                # below. If they ever disagreed, the catalog would introspect a
                # schema the rows are not in and come back empty — the data
                # invisible in Models/Catalog while the run reported success.
                # Pinned by test_the_catalog_is_synced_against_the_dataset_the_
                # rows_went_to, because sharing a local today is one refactor
                # away from not being true, and the failure is silent.
                dataset_name = destination_dataset_name(
                    dst_conn.connection_type.value, dst_config
                ) or to_dataset_name(upload.name)
                if uploaded_file:
                    resolved = resolve_uploaded_file_table_name(
                        configured_table_name=upload.dlt_config.get("table_name"),
                        original_name=uploaded_file.original_name,
                        previous_table_name=_previous_upload_table(
                            session,
                            org_id,
                            upload.id,
                            destination_type=dst_conn.connection_type,
                            dataset_name=dataset_name,
                        ),
                    )
                    if resolved:
                        dlt_config["table_name"] = resolved
                        if upload.dlt_config.get("table_name") != resolved:
                            upload.dlt_config = {
                                **(upload.dlt_config or {}),
                                "table_name": resolved,
                            }
                # core#1404. An incremental upload's runs share one pipeline name, the cursor's
                # identity, because dlt restores a cursor from the destination by name. Each run
                # still gets its own working directory, `pipeline_<run>_run_<run>`, which the
                # `finally` below removes and the hourly sweep still recognises by its run id; the
                # shared name is one level inside it. Every other upload keeps today's per-run name.
                pipeline_name = incremental_pipeline_name(
                    upload_id=upload.id,
                    source_type=src_conn.connection_type.value,
                    source_connection_id=src_conn.id,
                    destination_connection_id=dst_conn.id,
                    destination_schema=dataset_name,
                    dlt_config=dlt_config,
                )
                if pipeline_name is not None and pipelines_dir:
                    pipelines_dir = os.path.join(pipelines_dir, f"pipeline_{run_id}_run_{run_id}")
                runner = DltRunnerService(pipelines_dir=pipelines_dir)
                result = runner.execute(
                    pipeline_id=run_id,
                    pipeline_name=pipeline_name,
                    source_type=src_conn.connection_type.value,
                    source_config=src_config,
                    destination_type=dst_conn.connection_type.value,
                    destination_config=dst_config,
                    dlt_config=dlt_config,
                    dataset_name=dataset_name,
                    run_id=run_id,
                    cancel_check=lambda: execution_service.is_cancelled_now(
                        session, org_id, run_id
                    ),
                )
                rows = result["rows_loaded"]
                logs = str(result["load_info"])
                # ETL bytes_processed from LoadInfo file sizes (spec §5.5)
                bytes_processed = _extract_bytes_from_load_info(result.get("load_info"))
                if (
                    uploaded_file
                    and extracted_dir
                    and src_conn.connection_type.value == "csv"
                    and dlt_config.get("table_name")
                    and csv_upload_replaces_table(dlt_config)
                ):
                    incoming = _csv_header_columns(
                        extracted_dir,
                        uploaded_file.original_name,
                        delimiter=dlt_config.get("delimiter") or ",",
                        encoding=dlt_config.get("encoding") or "utf-8-sig",
                    )
                    drop_schema, drop_table = csv_drop_schema_and_table(
                        dst_conn.connection_type,
                        dst_config,
                        dataset_name,
                        dlt_config["table_name"],
                    )
                    drop_replaced_file_columns(
                        dst_config,
                        dst_conn.connection_type,
                        drop_schema,
                        drop_table,
                        incoming,
                    )
            finally:
                if extracted_dir and uploaded_file:
                    file_svc.cleanup_extracted(uploaded_file)

        # `bytes_processed` is set by whichever branch above ran (core#912). It
        # was previously handed to the hook and to nothing else, so the number
        # existed for the duration of this function and was then gone.
        execution_service.complete_run(
            session,
            org_id,
            run_id,
            rows_loaded=rows,
            logs=logs,
            bytes_processed=bytes_processed,
        )

        # core#1170 AC6. `jira` is deliberately left to dlt's auto-detection: an
        # offset paginator would page `rest/api/3/search` correctly and then
        # re-request the unpaginated `project` array forever, and a hang is worse
        # than a short table. **That trade is right.** What was wrong is that its
        # consequence lived only in a source comment — a user whose table came
        # back short had nothing on the run saying why, which is this spec's
        # subject exactly: a verdict (SUCCESS, n rows) the product had not earned
        # the right to present without qualification.
        #
        # ⚠️ Derived from `SAAS_PAGINATION_EXEMPT`, never from a literal, so a
        # second entry is covered on the day it is added rather than the day
        # someone remembers this line exists.
        #
        # Diagnostics only, and deliberately: status and `rows_loaded` are
        # untouched. The load did succeed; what is uncertain is whether it is
        # complete, and saying so is not the same as calling it a failure.
        pagination_note = SAAS_PAGINATION_EXEMPT.get(src_conn.connection_type.value)
        if pagination_note:
            execution_service.append_logs(
                session,
                org_id,
                run_id,
                f"NOTE: Datanika does not paginate '{src_conn.connection_type.value}' "
                "requests, so this table may be short if the source returned more than "
                f"one page. Why: {pagination_note}",
            )

        table_count = 1  # fallback
        # core#1398: what the sync found, as data, for `/models` to name per upload. The run's log
        # keeps the prose below, and this records the same distinction.
        catalog_verdict, catalog_schema = CatalogSyncVerdict.CATALOGUED, None
        try:
            table_count = _sync_catalog_after_upload(
                session,
                org_id,
                upload,
                dst_conn,
                dst_config,
                dataset_name,
            )
        except Exception as exc:
            logger.exception("Catalog sync failed (non-fatal)")
            catalog_verdict = CatalogSyncVerdict.UNREADABLE
            # Non-fatal to the run, but not invisible: the load succeeded and
            # the data is there, while Models/Catalog will not show it. Saying
            # so on the run is the difference between a user filing a bug and
            # a user concluding the product does not work (core#494).
            execution_service.append_logs(
                session,
                org_id,
                run_id,
                "WARNING: the data loaded successfully, but the catalog sync failed, "
                "so these tables will not appear under Models/Catalog: "
                f"{exc.__class__.__name__}: {exc}",
            )
        else:
            # A sync that *succeeds* and finds nothing is the other half of
            # core#494, and it was still silent (core#883).
            #
            # `get_table_names(schema=<missing>)` returns `[]` rather than
            # raising on every dialect we support, so a destination dataset
            # that was deleted, renamed or mistyped introspects exactly like an
            # empty one. `_sync_catalog_after_upload` then writes no entries and
            # returns 0 *as a success value*, which nothing branches on — the
            # run goes green with a row count, `/models` stays empty, and the
            # `except` warning above never fires.
            #
            # Rows loaded with no tables found is a contradiction, and it is the
            # one condition that needs no knowledge of WHICH of those causes
            # applies. `rows == 0` with no tables is a legitimately empty load
            # and stays silent, which is what keeps this from being always-on.
            #
            # Diagnostics only: status, `rows_loaded` and `table_count` are
            # untouched. The load did succeed; the catalog is what is missing.
            if table_count == 0:
                catalog_verdict = CatalogSyncVerdict.NO_TABLES if rows else CatalogSyncVerdict.EMPTY
                catalog_schema = dataset_name if rows else None
            if rows and table_count == 0:
                execution_service.append_logs(
                    session,
                    org_id,
                    run_id,
                    f"WARNING: the data loaded successfully ({rows} rows), but no tables "
                    f"were found in destination schema '{dataset_name}', so nothing will "
                    "appear under Models/Catalog. Check that the destination connection's "
                    "dataset/schema matches where the rows were written, and that it still "
                    "exists.",
                )

        finished = get_org_run(session, org_id, run_id)
        if finished is not None:
            finished.catalog_sync_verdict = catalog_verdict.value
            finished.catalog_sync_schema = catalog_schema

        upload.status = UploadStatus.ACTIVE
        session.flush()
        if own_session:
            session.commit()

    except Exception as exc:
        if own_session:
            session.rollback()
        execution_service.fail_run(
            session,
            org_id,
            run_id,
            error_message=str(exc),
            logs=traceback.format_exc(),
        )
        run_obj = get_org_run(session, org_id, run_id)
        if run_obj:
            upload = session.execute(
                select(Upload).where(Upload.id == run_obj.target_id, Upload.org_id == org_id)
            ).scalar_one_or_none()
            if upload:
                upload.status = UploadStatus.ERROR
                session.flush()
        if own_session:
            session.commit()

    else:
        # Metering lives in `else`, not at the end of `try` (core#522).
        #
        # It used to fire before `flush`/`commit`, so a commit failure after a
        # successful load ended the run FAILED having *already been billed* —
        # and cloud's handlers meter on their own session and commit
        # independently, so the rollback did not take the ledger row with it.
        # `else` runs only when the whole `try` completed, which makes the
        # ordering structural: no future statement added inside `try` can slip
        # in front of it, and anything that raises there skips it.
        #
        # It stays ahead of `finally`, which closes the session the handlers
        # are handed.
        #
        # Trade-off, taken deliberately: if the worker dies between the commit
        # and here, the run is under-metered rather than over-metered. That is
        # the right direction to fail — and the comment below was only ever
        # strictly true at this point.
        # `announce`, not `emit`: the run is already complete, so no subscriber
        # may veto it or starve the ones behind it (core#456). session/run_id/
        # status are what the notification handlers need to say *which* run
        # succeeded — without them the feature is alive but says nothing.
        #
        # core#657 AC4 — `status` is deliberately NOT passed. `announce_completion`
        # reads it from the run. A cancelled load still reaches this line after the
        # worker stops further loading and settles the run as cancelled. Passing the
        # literal "success" billed a run the user stopped. cloud's `_is_billable`
        # rejects "cancelled".
        execution_service.announce_completion(
            session,
            org_id,
            run_id,
            "run.upload_completed",
            target_type="upload",
            target_id=upload.id,
            table_count=table_count,
            bytes_processed=bytes_processed,
            # core#910. The dimension `SPEC_GB_THROUGHPUT_METRICS` §3.1/§3.3 and
            # `SPEC_VOLUME_METERING` §8 specify on the bytes counter, and the
            # reason §6's panel 5 is the one Prometheus-backed panel on the
            # Volume Metrics dashboard. It is a property of an *ingestion* run,
            # so it is passed here and deliberately nowhere else — the model and
            # transformation completions carry no bytes at all, and labelling
            # them would name rows that do not exist.
            #
            # `.value`, not the member: `UploadMode` is a StrEnum, so the two
            # compare equal everywhere except where the value is written to a
            # ledger column or rendered into a Prometheus label — i.e. exactly
            # where this one is going. `handle_bytes_processed` already ends in
            # `**_kwargs`, so this is safe to ship ahead of the cloud half.
            mode=upload.mode.value,
        )

    finally:
        if beating is not None:
            beating.__exit__(None, None, None)
        # core#1460: stop redacting with this run's connection secrets once nothing more is stored.
        if held_secrets is not None:
            release_run_secrets(held_secrets)
        # Clean up dlt working directory regardless of success/failure
        try:
            from datanika.config import settings as _cleanup_cfg

            DltRunnerService(pipelines_dir=_cleanup_cfg.dlt_pipelines_dir).cleanup_pipeline(
                pipeline_id=run_id, run_id=run_id
            )
        except Exception:
            # Cleanup failure must not turn a successful upload into a failed
            # task. It does, however, leak a working directory per run, and the
            # hourly `cleanup_orphaned_dlt_dirs` sweep then quietly absorbs the
            # symptom -- so without this line a systematic cleanup failure looks
            # like normal disk growth (core#723).
            logger.exception("dlt working directory not cleaned up: run_id=%s", run_id)
        if own_session:
            session.close()


@celery_app.task(bind=True, name="datanika.run_upload", max_retries=None)
def run_upload_task(
    self,
    run_id: int,
    org_id: int,
    scheduled: bool = False,
    slot_attempts: int = 0,
    dep_attempts: int = 0,
    dep_unsatisfied_at: str | None = None,
    dep_in_progress_at: str | None = None,
):
    """Celery entry point for upload execution."""
    from datanika.tasks.delivery import duplicate_delivery
    from datanika.tasks.slot_wait import run_when_slot_available, wait_kwargs

    if duplicate_delivery(org_id, run_id):
        return

    if scheduled:
        from datanika.tasks.dependency_helpers import check_deps_or_retry

        check_deps_or_retry(
            self,
            run_id,
            org_id,
            NodeType.UPLOAD,
            dep_attempts=dep_attempts,
            dep_unsatisfied_at=dep_unsatisfied_at,
            dep_in_progress_at=dep_in_progress_at,
            retry_kwargs=wait_kwargs(
                run_id=run_id,
                org_id=org_id,
                scheduled=scheduled,
                slot_attempts=slot_attempts,
                dep_attempts=dep_attempts,
                dep_unsatisfied_at=dep_unsatisfied_at,
                dep_in_progress_at=dep_in_progress_at,
            ),
        )

    # core#1352: a run that ended FAILED must not end its task as a Celery SUCCESS.
    # core#1763: the slot wait fails the run instead of leaving it pending, and it does
    # not share a retry budget with the dependency wait above.
    run_when_slot_available(
        self,
        kind="upload",
        body=lambda: run_upload(run_id=run_id, org_id=org_id),
        run_id=run_id,
        org_id=org_id,
        scheduled=scheduled,
        slot_attempts=slot_attempts,
        dep_attempts=dep_attempts,
        # The dependency check has returned. A slot retry must not carry its clocks.
        dep_unsatisfied_at=None,
        dep_in_progress_at=None,
    )
