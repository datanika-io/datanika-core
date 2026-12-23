"""Transformation execution Celery tasks."""

import logging
import traceback

from sqlalchemy import select
from sqlalchemy.orm import Session

from datanika.errors import UserFacingError
from datanika.models.catalog_entry import CatalogEntryType
from datanika.models.connection import Connection
from datanika.models.dependency import NodeType
from datanika.models.run import RunStatus
from datanika.models.transformation import Transformation
from datanika.models.user import Organization
from datanika.services.catalog_service import CatalogService
from datanika.services.connection_service import _build_sa_url
from datanika.services.dbt_project import DbtProjectService, describe_dbt_failure
from datanika.services.execution_service import (
    ExecutionService,
    get_org_run,
    hold_run_secrets,
    release_run_secrets,
)
from datanika.tasks.celery_app import celery_app

logger = logging.getLogger(__name__)
execution_service = ExecutionService()


def _sync_catalog_after_transformation(
    session: Session,
    org_id: int,
    transformation: Transformation,
    dbt_svc: DbtProjectService,
    dst_conn: Connection | None = None,
    dst_config: dict | None = None,
) -> None:
    """Sync catalog entry and write model YML after a successful transformation run."""
    catalog_svc = CatalogService()
    dbt_config = {"materialized": transformation.materialization.value}
    if transformation.tags:
        dbt_config["tags"] = transformation.tags

    # Introspect columns from destination DB
    columns = []
    if dst_conn is not None and dst_config is not None:
        try:
            sa_url = _build_sa_url(dst_config, dst_conn.connection_type)
            introspected = catalog_svc.introspect_tables(
                sa_url,
                schema_name=transformation.schema_name,
                table_names=[transformation.name],
            )
            if introspected:
                columns = introspected[0].get("columns", [])
        except Exception:
            logger.exception(
                "Column introspection failed for %s.%s (non-fatal)",
                transformation.schema_name,
                transformation.name,
            )

    catalog_svc.upsert_entry(
        session,
        org_id,
        entry_type=CatalogEntryType.DBT_MODEL,
        origin_type=NodeType.TRANSFORMATION,
        origin_id=transformation.id,
        table_name=transformation.name,
        schema_name=transformation.schema_name,
        dataset_name=transformation.schema_name,
        columns=columns,
        description=transformation.description,
        dbt_config=dbt_config,
    )
    dbt_svc.write_model_yml(
        org_id,
        transformation.name,
        transformation.schema_name,
        columns=columns,
        description=transformation.description,
        dbt_config=dbt_config,
    )


def run_transformation(
    run_id: int,
    org_id: int,
    session: Session | None = None,
) -> None:
    """Execute a dbt transformation.

    When called from Celery, ``session`` is created internally.
    Tests pass it directly — in that case, the caller manages transaction
    boundaries (no commit/rollback here).
    """
    own_session = session is None
    #: True only once dbt reported success and the run was completed. The announce in `else`
    #: reads it, so a run recorded FAILED is never announced as completed (core#1361).
    completed = False
    if own_session:
        from datanika.db import get_sync_session

        session = get_sync_session()

    held_secrets = None
    beating = None
    try:
        # core#657 §7 2a, the pre-flight checkpoint — before the quota gate (see run_upload).
        if execution_service.skip_if_cancelled(session, org_id, run_id):
            if own_session:
                session.commit()
            return

        # core#1764. Claim before the quota gate. A redelivery must not fail this run.
        from datanika.tasks.delivery import leave_without_starting

        run = get_org_run(session, org_id, run_id)
        if run is None or run.status != RunStatus.PENDING:
            leave_without_starting(session, org_id, run_id, run, own_session=own_session)
            return
        started = execution_service.start_run(session, org_id, run_id)
        if started is None or started.status != RunStatus.RUNNING:
            leave_without_starting(session, org_id, run_id, started, own_session=own_session)
            return

        # Standalone transformations are Path A with predicted_runs=1,
        # per datanika-cloud/docs/billing_contract.md.
        from datanika.hooks import emit

        emit("run.before_execute", session=session, org_id=org_id, predicted_runs=1)
        if own_session:
            session.commit()

        # core#1764. Writing the model and clean_target sit under the tick.
        from datanika.tasks.run_heartbeat import heartbeat_while_working

        beating = heartbeat_while_working(org_id, run_id)
        beating.__enter__()

        run = get_org_run(session, org_id, run_id)
        transformation = session.execute(
            select(Transformation).where(
                Transformation.id == run.target_id,
                Transformation.org_id == org_id,
            )
        ).scalar_one_or_none()

        if transformation is None:
            raise UserFacingError(
                f"Transformation not found: target_id={run.target_id}, org_id={org_id}"
            )

        from datanika.config import settings
        from datanika.services.connection_service import ConnectionService
        from datanika.services.encryption import EncryptionService

        org = session.get(Organization, org_id)
        default_schema = org.default_dbt_schema if org else "datanika"

        dbt_svc = DbtProjectService(settings.dbt_projects_dir)
        dbt_svc.ensure_project(org_id)

        # Generate profiles.yml from the transformation's destination connection
        dst_conn = None
        dst_config = None
        if transformation.destination_connection_id:
            encryption = EncryptionService(settings.credential_encryption_key)
            conn_svc = ConnectionService(encryption)
            dst_conn = conn_svc.get_connection(
                session, org_id, transformation.destination_connection_id
            )
            if dst_conn:
                dst_config = conn_svc.get_connection_config(
                    session, org_id, transformation.destination_connection_id
                )
                # core#1460: from here on, nothing this run stores carries its secrets.
                held_secrets = hold_run_secrets(dst_config)
                if dst_config:
                    dbt_svc.generate_profiles_yml(
                        org_id,
                        dst_conn.connection_type.value,
                        dst_config,
                        default_schema=default_schema,
                    )

        dbt_svc.write_model(
            org_id,
            transformation.name,
            transformation.sql_body,
            schema_name=transformation.schema_name,
            materialization=transformation.materialization.value,
            incremental_config=transformation.incremental_config,
        )
        dbt_svc.clean_target(org_id)
        # core#657 §7 2a, immediately before the engine.
        if execution_service.skip_if_cancelled(session, org_id, run_id):
            if own_session:
                session.commit()
            return
        result = dbt_svc.run_model(org_id, transformation.name)

        # core#1361. dbt reports a failed model through `success` and does not raise. Measured on
        # dbt-core 1.11.14 against real DuckDB: SQL that fails in the warehouse, and a `ref` that
        # does not resolve, both come back with `success` false and nothing raised. This used to
        # read nothing, so such a run was recorded SUCCESS with dbt's error only in `logs`,
        # announced as completed, and invisible to core#1352's check in the Celery wrapper, which
        # reads the row. Same shape as `run_pipeline`'s dbt-failure branch: record the failure
        # with dbt's own message, skip the catalog sync, announce nothing.
        #
        # `is True` rather than truthiness: dbt's verdict is a bool, so a value that is not one,
        # such as a stand-in that never set it, must not read as success.
        if result["success"] is True:
            from datanika.services.lineage_service import remember_project_manifest

            remember_project_manifest(session, org_id)
            execution_service.complete_run(
                session,
                org_id,
                run_id,
                rows_loaded=result["rows_affected"],
                logs=result["logs"],
            )

            try:
                _sync_catalog_after_transformation(
                    session, org_id, transformation, dbt_svc, dst_conn, dst_config
                )
            except Exception:
                logger.exception("Catalog sync failed (non-fatal)")

            completed = True
        else:
            execution_service.fail_run(
                session,
                org_id,
                run_id,
                error_message=describe_dbt_failure(result, transformation.name),
                logs=result["logs"],
            )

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
        if own_session:
            session.commit()

    else:
        # After the commit, not before it (core#522) — a commit failure used to
        # end the run FAILED having already been metered, and cloud commits the
        # ledger row on its own session so the rollback did not undo it. `else`
        # makes the ordering structural and still runs before `finally` closes
        # the session the handlers receive.
        # See upload_tasks: announced, not emitted (core#456), and `status` read from
        # the run rather than hardcoded (core#657 AC4).
        # `completed` stays False when dbt reported a failure: that run is FAILED, and a failed
        # run is not announced as completed (core#1361), as in `run_pipeline`.
        if completed:
            execution_service.announce_completion(
                session,
                org_id,
                run_id,
                "run.transformation_completed",
                target_type="transformation",
                target_id=transformation.id,
            )

    finally:
        if beating is not None:
            beating.__exit__(None, None, None)
        # core#1460: stop redacting with this run's connection secrets once nothing more is stored.
        if held_secrets is not None:
            release_run_secrets(held_secrets)
        if own_session:
            session.close()


@celery_app.task(bind=True, name="datanika.run_transformation", max_retries=None)
def run_transformation_task(
    self,
    run_id: int,
    org_id: int,
    scheduled: bool = False,
    slot_attempts: int = 0,
    dep_attempts: int = 0,
    dep_unsatisfied_at: str | None = None,
    dep_in_progress_at: str | None = None,
):
    """Celery entry point for transformation execution."""
    from datanika.tasks.delivery import duplicate_delivery
    from datanika.tasks.slot_wait import run_when_slot_available, wait_kwargs

    if duplicate_delivery(org_id, run_id):
        return

    if scheduled:
        from datanika.models.dependency import NodeType
        from datanika.tasks.dependency_helpers import check_deps_or_retry

        check_deps_or_retry(
            self,
            run_id,
            org_id,
            NodeType.TRANSFORMATION,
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

    # core#1352: a run that ended FAILED must not end its task as a Celery SUCCESS. This covers a
    # dbt model that failed without raising only since core#1361: before that, such a run was
    # recorded SUCCESS, so this check had nothing to see.
    run_when_slot_available(
        self,
        kind="transformation",
        body=lambda: run_transformation(run_id=run_id, org_id=org_id),
        run_id=run_id,
        org_id=org_id,
        scheduled=scheduled,
        slot_attempts=slot_attempts,
        dep_attempts=dep_attempts,
        # The dependency check has returned. A slot retry must not carry its clocks.
        dep_unsatisfied_at=None,
        dep_in_progress_at=None,
    )
