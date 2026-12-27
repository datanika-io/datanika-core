"""Place saved dependency edges as ranked nodes and directed segments."""

from __future__ import annotations

from collections import defaultdict, deque

NODE_WIDTH = 220
NODE_HEIGHT = 52
COL_GAP = 88
ROW_GAP = 20
PAD = 16
MAX_LABEL_CHARS = 24


def _node_key(node_type: str, node_id: int) -> str:
    return f"{node_type}:{node_id}"


def fit_node_label(label: str) -> str:
    """Return a label that stays inside the node box."""
    if len(label) <= MAX_LABEL_CHARS:
        return label
    return label[: MAX_LABEL_CHARS - 1] + "…"


def _strongly_connected(nodes: list[str], outgoing: dict[str, set[str]]) -> list[list[str]]:
    index = 0
    stack: list[str] = []
    on_stack: set[str] = set()
    indices: dict[str, int] = {}
    low: dict[str, int] = {}
    components: list[list[str]] = []

    def strongconnect(node: str) -> None:
        nonlocal index
        indices[node] = index
        low[node] = index
        index += 1
        stack.append(node)
        on_stack.add(node)
        for nxt in sorted(outgoing[node]):
            if nxt not in indices:
                strongconnect(nxt)
                low[node] = min(low[node], low[nxt])
            elif nxt in on_stack:
                low[node] = min(low[node], indices[nxt])
        if low[node] == indices[node]:
            component: list[str] = []
            while True:
                member = stack.pop()
                on_stack.remove(member)
                component.append(member)
                if member == node:
                    break
            components.append(component)

    for node in nodes:
        if node not in indices:
            strongconnect(node)
    return components


def _column_by_key(labels: dict[str, str], outgoing: dict[str, set[str]]) -> dict[str, int]:
    nodes = sorted(labels)
    components = _strongly_connected(nodes, outgoing)
    scc_of = {key: i for i, component in enumerate(components) for key in component}
    scc_out: dict[int, set[int]] = defaultdict(set)
    scc_in: dict[int, int] = {i: 0 for i in range(len(components))}
    for source, targets in outgoing.items():
        for target in targets:
            left, right = scc_of[source], scc_of[target]
            if left != right and right not in scc_out[left]:
                scc_out[left].add(right)
                scc_in[right] += 1

    scc_rank = {i: 0 for i in range(len(components))}
    queue = deque(sorted(i for i, degree in scc_in.items() if degree == 0))
    while queue:
        current = queue.popleft()
        for nxt in sorted(scc_out[current]):
            scc_rank[nxt] = max(scc_rank[nxt], scc_rank[current] + 1)
            scc_in[nxt] -= 1
            if scc_in[nxt] == 0:
                queue.append(nxt)

    ordered_sccs = sorted(range(len(components)), key=lambda i: (scc_rank[i], i))
    preds: dict[int, set[int]] = defaultdict(set)
    for source, targets in scc_out.items():
        for target in targets:
            preds[target].add(source)

    column_start = {i: 0 for i in range(len(components))}
    size = {i: len(components[i]) for i in range(len(components))}
    for scc in ordered_sccs:
        if preds[scc]:
            column_start[scc] = max(column_start[pred] + size[pred] for pred in preds[scc])

    columns: dict[str, int] = {}
    for scc, component in enumerate(components):
        members = sorted(component, key=lambda key: (labels[key], key))
        for offset, key in enumerate(members):
            columns[key] = column_start[scc] + offset
    return columns


def layout_dependency_graph(rows: list[dict]) -> tuple[list[dict], list[dict]]:
    """Return positioned nodes and directed edges for the saved graph.

    Rank 0 holds sources. Each downstream node sits in a later column than
    every upstream node that feeds it, including when a saved cycle is present.
    An empty edge list yields an empty graph.
    """
    if not rows:
        return [], []

    labels: dict[str, str] = {}
    types: dict[str, str] = {}
    outgoing: dict[str, set[str]] = defaultdict(set)
    edge_rows: list[tuple[int, str, str]] = []

    for row in rows:
        source = _node_key(str(row["upstream_type"]), int(row["upstream_id"]))
        target = _node_key(str(row["downstream_type"]), int(row["downstream_id"]))
        labels[source] = str(row["upstream_name"])
        labels[target] = str(row["downstream_name"])
        types[source] = str(row["upstream_type"])
        types[target] = str(row["downstream_type"])
        outgoing[source].add(target)
        outgoing.setdefault(target, set())
        edge_rows.append((int(row["id"]), source, target))

    column_of = _column_by_key(labels, outgoing)
    columns: dict[int, list[str]] = defaultdict(list)
    for key, column in column_of.items():
        columns[column].append(key)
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
                    "display_label": fit_node_label(labels[key]),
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
