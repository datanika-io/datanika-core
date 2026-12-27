"""Place saved dependency edges as ranked nodes and directed segments."""

from __future__ import annotations

from collections import defaultdict, deque

NODE_WIDTH = 220
NODE_HEIGHT = 52
COL_GAP = 88
ROW_GAP = 20
PAD = 16


def _node_key(node_type: str, node_id: int) -> str:
    return f"{node_type}:{node_id}"


def layout_dependency_graph(rows: list[dict]) -> tuple[list[dict], list[dict]]:
    """Return positioned nodes and directed edges for the saved graph.

    Rank 0 holds sources. Each downstream node sits in a later column than
    every upstream node that feeds it. An empty edge list yields an empty graph.
    """
    if not rows:
        return [], []

    labels: dict[str, str] = {}
    types: dict[str, str] = {}
    outgoing: dict[str, set[str]] = defaultdict(set)
    indegree: dict[str, int] = defaultdict(int)
    edge_rows: list[tuple[int, str, str]] = []

    for row in rows:
        source = _node_key(str(row["upstream_type"]), int(row["upstream_id"]))
        target = _node_key(str(row["downstream_type"]), int(row["downstream_id"]))
        labels[source] = str(row["upstream_name"])
        labels[target] = str(row["downstream_name"])
        types[source] = str(row["upstream_type"])
        types[target] = str(row["downstream_type"])
        if target not in outgoing[source]:
            outgoing[source].add(target)
            indegree[target] += 1
        indegree.setdefault(source, 0)
        edge_rows.append((int(row["id"]), source, target))

    rank = {key: 0 for key in labels}
    remaining = dict(indegree)
    queue = deque(sorted(key for key, degree in remaining.items() if degree == 0))
    seen = 0
    while queue:
        current = queue.popleft()
        seen += 1
        for nxt in sorted(outgoing[current]):
            rank[nxt] = max(rank[nxt], rank[current] + 1)
            remaining[nxt] -= 1
            if remaining[nxt] == 0:
                queue.append(nxt)
    if seen < len(labels):
        leftover_rank = max(rank.values(), default=0) + 1
        for key, degree in remaining.items():
            if degree > 0:
                rank[key] = leftover_rank

    columns: dict[int, list[str]] = defaultdict(list)
    for key in labels:
        columns[rank[key]].append(key)
    for column in columns.values():
        column.sort(key=lambda key: (labels[key], key))

    nodes: list[dict] = []
    positions: dict[str, tuple[int, int]] = {}
    max_col = max(columns, default=0)
    max_rows = max((len(column) for column in columns.values()), default=1)
    for col in range(max_col + 1):
        for row_index, key in enumerate(columns.get(col, [])):
            x = PAD + col * (NODE_WIDTH + COL_GAP)
            y = PAD + row_index * (NODE_HEIGHT + ROW_GAP)
            positions[key] = (x, y)
            nodes.append(
                {
                    "key": key,
                    "label": labels[key],
                    "node_type": types[key],
                    "x": x,
                    "y": y,
                }
            )

    edges: list[dict] = []
    for edge_id, source, target in edge_rows:
        sx, sy = positions[source]
        tx, ty = positions[target]
        edges.append(
            {
                "id": edge_id,
                "source": source,
                "target": target,
                "x1": sx + NODE_WIDTH,
                "y1": sy + NODE_HEIGHT // 2,
                "x2": tx,
                "y2": ty + NODE_HEIGHT // 2,
            }
        )

    width = PAD * 2 + (max_col + 1) * NODE_WIDTH + max_col * COL_GAP
    height = PAD * 2 + max_rows * NODE_HEIGHT + max(max_rows - 1, 0) * ROW_GAP
    for node in nodes:
        node["canvas_width"] = width
        node["canvas_height"] = height
    return nodes, edges


def graph_canvas_size(nodes: list[dict]) -> tuple[int, int]:
    if not nodes:
        return 0, 0
    return int(nodes[0]["canvas_width"]), int(nodes[0]["canvas_height"])
