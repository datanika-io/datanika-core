"""Persist and read one organization's data lineage.

The manifest's sources and models are stored whole. Loads are the uploads
already stored for the org, with the relation the catalog already recorded.
Nothing here opens a warehouse connection.
"""

import json
import logging
from collections import defaultdict
from pathlib import Path

from sqlalchemy import delete, select
from sqlalchemy.orm import Session

from datanika.models.catalog_entry import CatalogEntry
from datanika.models.connection import Connection
from datanika.models.dependency import NodeType
from datanika.models.lineage import LineageEdge, LineageNode
from datanika.models.upload import Upload
from datanika.services.naming import to_snake_case

logger = logging.getLogger(__name__)

KIND_LOAD = "load"
KIND_MODEL = "model"
KIND_SOURCE = "source"
_KIND_ORDER = {KIND_LOAD: 0, KIND_MODEL: 1, KIND_SOURCE: 2}
_NODE_FIELDS = (
    "node_key",
    "kind",
    "name",
    "relation",
    "schema_name",
    "materialization",
    "upload_id",
    "connection_id",
)


def persist_manifest(session: Session, org_id: int, manifest: dict) -> None:
    """Replace this org's graph when ``manifest`` has a ``parent_map`` dict.

    Any other shape, including a missing map, stores nothing and does not raise.
    """
    if not isinstance(manifest, dict) or not isinstance(manifest.get("parent_map"), dict):
        return

    sources = _source_records(manifest)
    models = _model_records(manifest)
    known = {row["node_key"] for row in sources} | {row["node_key"] for row in models}
    edges = _depends_on_edges(manifest, known)
    _attach_connections(session, org_id, sources)
    loads, load_edges = _load_records(session, org_id, sources, edges)
    edges.extend(load_edges)

    session.execute(delete(LineageEdge).where(LineageEdge.org_id == org_id))
    session.execute(delete(LineageNode).where(LineageNode.org_id == org_id))
    for row in (*sources, *models, *loads):
        session.add(LineageNode(org_id=org_id, **{key: row[key] for key in _NODE_FIELDS}))
    for from_key, to_key in edges:
        session.add(LineageEdge(org_id=org_id, from_key=from_key, to_key=to_key))
    session.flush()


def persist_project_manifest(session: Session, org_id: int, projects_dir: str) -> None:
    """Read ``target/manifest.json`` if it is still on disk. A missing file returns."""
    path = Path(projects_dir) / f"tenant_{org_id}" / "target" / "manifest.json"
    if not path.is_file():
        return
    try:
        manifest = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, UnicodeError, json.JSONDecodeError):
        return
    persist_manifest(session, org_id, manifest)


def remember_project_manifest(session: Session, org_id: int) -> None:
    """Persist after a successful run or compile. A failure here does not replace the run."""
    from datanika.config import settings

    try:
        persist_project_manifest(session, org_id, settings.dbt_projects_dir)
    except Exception:
        logger.exception("Lineage persist failed (non-fatal)")


def read_lineage(session: Session, org_id: int) -> list[LineageNode]:
    """This org's nodes, loads first, then models, then sources.

    An upload already stored for the org is included when the graph has no
    load row yet. That read does not write and does not open a warehouse.
    """
    rows = list(
        session.scalars(
            select(LineageNode).where(
                LineageNode.org_id == org_id,
                LineageNode.deleted_at.is_(None),
            )
        ).all()
    )
    if not any(node.kind == KIND_LOAD for node in rows):
        live, _unused = _load_records(session, org_id, [], [])
        for row in live:
            rows.append(LineageNode(org_id=org_id, **{key: row[key] for key in _NODE_FIELDS}))
    return sorted(rows, key=lambda node: (_KIND_ORDER.get(node.kind, 9), node.name, node.node_key))


def edge_labels(session: Session, org_id: int) -> list[str]:
    """Load-to-model and model-to-model edges, as ``from → to`` names."""
    nodes = read_lineage(session, org_id)
    names = {node.node_key: node.name for node in nodes if node.kind in (KIND_LOAD, KIND_MODEL)}
    labels: list[str] = []
    seen: set[str] = set()
    edges = session.scalars(
        select(LineageEdge).where(LineageEdge.org_id == org_id, LineageEdge.deleted_at.is_(None))
    ).all()
    for edge in edges:
        left = names.get(edge.from_key)
        right = names.get(edge.to_key)
        if left is None or right is None:
            continue
        label = f"{left} → {right}"
        if label not in seen:
            seen.add(label)
            labels.append(label)
    return labels


def downstream_of(session: Session, org_id: int, node_key: str) -> list[str]:
    """Model names reachable from ``node_key``. The start node is not included."""
    nodes = read_lineage(session, org_id)
    by_key = {node.node_key: node for node in nodes}
    children: dict[str, list[str]] = defaultdict(list)
    edges = session.scalars(
        select(LineageEdge).where(LineageEdge.org_id == org_id, LineageEdge.deleted_at.is_(None))
    ).all()
    for edge in edges:
        children[edge.from_key].append(edge.to_key)

    names: list[str] = []
    seen: set[str] = set()
    pending = list(children.get(node_key, []))
    while pending:
        key = pending.pop(0)
        if key in seen:
            continue
        seen.add(key)
        node = by_key.get(key)
        if node is not None and node.kind == KIND_MODEL:
            names.append(node.name)
        pending.extend(children.get(key, []))
    return names


def _source_records(manifest: dict) -> list[dict]:
    records = []
    for key, raw in (manifest.get("sources") or {}).items():
        if not isinstance(raw, dict):
            continue
        node_key = str(raw.get("unique_id") or key)
        name = str(raw.get("name") or node_key)
        schema_name = str(raw.get("schema") or raw.get("source_name") or "")
        records.append(
            {
                "node_key": node_key,
                "kind": KIND_SOURCE,
                "name": name,
                "relation": _relation_text(raw, schema_name, name),
                "schema_name": schema_name or None,
                "materialization": None,
                "upload_id": None,
                "connection_id": None,
                "match_keys": _relation_keys(raw, schema_name, name),
                "source_name": str(raw.get("source_name") or ""),
            }
        )
    return records


def _model_records(manifest: dict) -> list[dict]:
    records = []
    for key, raw in (manifest.get("nodes") or {}).items():
        if not isinstance(raw, dict) or raw.get("resource_type") != "model":
            continue
        node_key = str(raw.get("unique_id") or key)
        name = str(raw.get("name") or node_key)
        schema_name = str(raw.get("schema") or "")
        config = raw.get("config") if isinstance(raw.get("config"), dict) else {}
        materialized = config.get("materialized")
        records.append(
            {
                "node_key": node_key,
                "kind": KIND_MODEL,
                "name": name,
                "relation": _relation_text(raw, schema_name, name),
                "schema_name": schema_name or None,
                "materialization": str(materialized) if materialized else None,
                "upload_id": None,
                "connection_id": None,
            }
        )
    return records


def _depends_on_edges(manifest: dict, known: set[str]) -> list[tuple[str, str]]:
    edges: list[tuple[str, str]] = []
    seen: set[tuple[str, str]] = set()
    pools = []
    if isinstance(manifest.get("sources"), dict):
        pools.append(manifest["sources"])
    if isinstance(manifest.get("nodes"), dict):
        pools.append(manifest["nodes"])
    for pool in pools:
        for key, raw in pool.items():
            if not isinstance(raw, dict):
                continue
            origin = str(raw.get("unique_id") or key)
            if origin not in known:
                continue
            depends = raw.get("depends_on")
            if isinstance(depends, dict):
                parents = list(depends.get("nodes") or [])
            elif isinstance(depends, list):
                parents = list(depends)
            else:
                parents = []
            for parent in parents:
                pair = (str(parent), origin)
                if pair[0] in known and pair not in seen:
                    seen.add(pair)
                    edges.append(pair)
    return edges


def _attach_connections(session: Session, org_id: int, sources: list[dict]) -> None:
    connections = session.scalars(
        select(Connection).where(Connection.org_id == org_id, Connection.deleted_at.is_(None))
    ).all()
    by_name = {to_snake_case(conn.name): conn.id for conn in connections}
    for source in sources:
        for candidate in (source["source_name"], source["name"]):
            matched = by_name.get(to_snake_case(candidate)) if candidate else None
            if matched is not None:
                source["connection_id"] = matched
                break


def _load_records(
    session: Session,
    org_id: int,
    sources: list[dict],
    edges: list[tuple[str, str]],
) -> tuple[list[dict], list[tuple[str, str]]]:
    readers: dict[str, list[str]] = defaultdict(list)
    for from_key, to_key in edges:
        readers[from_key].append(to_key)
    relation_to_source: dict[str, str] = {}
    for source in sources:
        for relation in source["match_keys"]:
            relation_to_source.setdefault(relation, source["node_key"])

    uploads = session.scalars(
        select(Upload).where(Upload.org_id == org_id, Upload.deleted_at.is_(None))
    ).all()
    entries = session.scalars(
        select(CatalogEntry).where(
            CatalogEntry.org_id == org_id,
            CatalogEntry.origin_type == NodeType.UPLOAD,
            CatalogEntry.deleted_at.is_(None),
        )
    ).all()
    by_upload: dict[int, list[CatalogEntry]] = defaultdict(list)
    for entry in entries:
        by_upload[entry.origin_id].append(entry)

    loads: list[dict] = []
    load_edges: list[tuple[str, str]] = []
    seen: set[tuple[str, str]] = set()
    for upload in uploads:
        known = by_upload.get(upload.id) or [None]
        for entry in known:
            if entry is None:
                relation = ""
                schema_name = None
                node_key = f"load:{upload.id}"
            else:
                relation = f"{entry.schema_name}.{entry.table_name}"
                schema_name = entry.schema_name
                node_key = f"load:{upload.id}:{relation}"
            loads.append(
                {
                    "node_key": node_key,
                    "kind": KIND_LOAD,
                    "name": upload.name,
                    "relation": relation or None,
                    "schema_name": schema_name,
                    "materialization": None,
                    "upload_id": upload.id,
                    "connection_id": entry.connection_id if entry is not None else None,
                }
            )
            source_key = relation_to_source.get(relation.lower())
            if source_key is None:
                continue
            for model_key in readers.get(source_key, []):
                pair = (node_key, model_key)
                if pair not in seen:
                    seen.add(pair)
                    load_edges.append(pair)
    return loads, load_edges


def _relation_text(raw: dict, schema_name: str, name: str) -> str | None:
    cleaned = _clean_relation(str(raw.get("relation_name") or ""))
    if cleaned:
        return cleaned
    if schema_name and name:
        return f"{schema_name}.{name}"
    return None


def _relation_keys(raw: dict, schema_name: str, name: str) -> set[str]:
    found: set[str] = set()
    source_name = str(raw.get("source_name") or "").strip()
    if schema_name and name:
        found.add(f"{schema_name}.{name}".lower())
    if source_name and name:
        found.add(f"{source_name}.{name}".lower())
    cleaned = _clean_relation(str(raw.get("relation_name") or ""))
    if cleaned:
        found.add(cleaned.lower())
    return found


def _clean_relation(value: str) -> str:
    return value.replace('"', "").replace("`", "").replace("[", "").replace("]", "").strip()
