"""Lineage stored from a manifest and the loads the org already has."""

from pathlib import Path

from datanika.models.catalog_entry import CatalogEntry, CatalogEntryType
from datanika.models.connection import Connection, ConnectionDirection, ConnectionType
from datanika.models.dependency import NodeType
from datanika.models.upload import Upload, UploadStatus
from datanika.models.user import Organization
from datanika.services.lineage_service import downstream_of, persist_manifest, read_lineage


def _manifest(
    *,
    source_relation: str = "raw.orders",
    staging: str = "stg_orders",
    mart: str = "mart_orders",
) -> dict:
    schema, table = source_relation.split(".", 1)
    source_id = f"source.proj.{schema}.{table}"
    staging_id = f"model.proj.{staging}"
    mart_id = f"model.proj.{mart}"
    return {
        "parent_map": {
            source_id: [],
            staging_id: [source_id],
            mart_id: [staging_id],
        },
        "sources": {
            source_id: {
                "unique_id": source_id,
                "resource_type": "source",
                "name": table,
                "source_name": schema,
                "schema": schema,
                "relation_name": source_relation,
            }
        },
        "nodes": {
            staging_id: {
                "unique_id": staging_id,
                "resource_type": "model",
                "name": staging,
                "schema": "staging",
                "relation_name": f"staging.{staging}",
                "config": {"materialized": "ephemeral"},
                "depends_on": {"nodes": [source_id]},
            },
            mart_id: {
                "unique_id": mart_id,
                "resource_type": "model",
                "name": mart,
                "schema": "mart",
                "relation_name": f"mart.{mart}",
                "config": {"materialized": "table"},
                "depends_on": {"nodes": [staging_id]},
            },
        },
    }


def _org(session, slug: str) -> Organization:
    org = Organization(name=slug, slug=slug)
    session.add(org)
    session.flush()
    return org


def _load(session, org: Organization, name: str, schema: str, table: str) -> Upload:
    source = Connection(
        org_id=org.id,
        name="file",
        connection_type=ConnectionType.CSV,
        direction=ConnectionDirection.SOURCE,
        config_encrypted="enc",
    )
    destination = Connection(
        org_id=org.id,
        name=schema,
        connection_type=ConnectionType.DUCKDB,
        direction=ConnectionDirection.DESTINATION,
        config_encrypted="enc",
    )
    session.add_all([source, destination])
    session.flush()
    upload = Upload(
        org_id=org.id,
        name=name,
        source_connection_id=source.id,
        destination_connection_id=destination.id,
        status=UploadStatus.ACTIVE,
        dlt_config={},
    )
    session.add(upload)
    session.flush()
    session.add(
        CatalogEntry(
            org_id=org.id,
            entry_type=CatalogEntryType.SOURCE_TABLE,
            origin_type=NodeType.UPLOAD,
            origin_id=upload.id,
            table_name=table,
            schema_name=schema,
            dataset_name=schema,
            connection_id=destination.id,
            columns=[],
        )
    )
    session.flush()
    return upload


def test_load_downstream_contains_staging_and_mart(db_session):
    org = _org(db_session, "lineage-load")
    _load(db_session, org, "Orders load", "raw", "orders")
    persist_manifest(db_session, org.id, _manifest())

    nodes = read_lineage(db_session, org.id)
    drawn = [node for node in nodes if node.kind != "source"]
    model_at = next(i for i, node in enumerate(drawn) if node.kind == "model")
    assert model_at > 0
    assert all(node.kind == "load" for node in drawn[:model_at])

    load = next(node for node in nodes if node.kind == "load")
    assert set(downstream_of(db_session, org.id, load.node_key)) >= {
        "stg_orders",
        "mart_orders",
    }
    staging = next(node for node in nodes if node.name == "stg_orders")
    assert staging.materialization == "ephemeral"


def test_manifest_without_parent_map_stores_nothing_and_does_not_raise(db_session):
    org = _org(db_session, "lineage-keep")
    _load(db_session, org, "Orders load", "raw", "orders")
    persist_manifest(db_session, org.id, _manifest())
    before = {node.name for node in read_lineage(db_session, org.id)}
    assert "stg_orders" in before

    broken = _manifest()
    del broken["parent_map"]
    persist_manifest(db_session, org.id, broken)

    assert {node.name for node in read_lineage(db_session, org.id)} == before

    fresh = _org(db_session, "lineage-empty-manifest")
    persist_manifest(db_session, fresh.id, {"nodes": {}, "sources": {}})
    assert read_lineage(db_session, fresh.id) == []


def test_second_org_nodes_are_absent_from_the_first_org_read(db_session):
    first = _org(db_session, "lineage-first")
    second = _org(db_session, "lineage-second")
    _load(db_session, first, "Orders load", "raw", "orders")
    _load(db_session, second, "Secret load", "raw", "secret")
    persist_manifest(db_session, first.id, _manifest())
    persist_manifest(
        db_session,
        second.id,
        _manifest(source_relation="raw.secret", staging="stg_secret", mart="mart_secret"),
    )

    names = {node.name for node in read_lineage(db_session, first.id)}
    assert "mart_orders" in names
    assert "mart_secret" not in names
    assert "Secret load" not in names


def test_lineage_page_is_behind_the_pipelines_sign_in_gate():
    root = Path(__file__).resolve().parents[2]
    app = (root / "datanika" / "datanika.py").read_text(encoding="utf-8")
    assert 'route="/lineage"' in app
    assert "AuthState.check_auth, LineageState.load_lineage" in app
    page = (root / "datanika" / "ui" / "pages" / "lineage.py").read_text(encoding="utf-8")
    state = (root / "datanika" / "ui" / "state" / "lineage_state.py").read_text(encoding="utf-8")
    assert "dbt" not in page.lower()
    assert "dbt" not in state.lower()
