"""Place saved dependency edges as ranked nodes and directed segments."""

from __future__ import annotations

from collections import defaultdict, deque

NODE_WIDTH = 220
NODE_HEIGHT = 52
COL_GAP = 88
ROW_GAP = 20
PAD = 16
MAX_LABEL_CHARS = 24
MAX_LABEL_UNITS = 24
ROUTE_LANE = 18


def _node_key(node_type: str, node_id: int) -> str:
    return f"{node_type}:{node_id}"


def _char_units(char: str) -> int:
    return 2 if ord(char) > 127 else 1


def _label_units(label: str) -> int:
    return sum(_char_units(char) for char in label)


def _take_prefix(label: str, max_chars: int, max_units: int) -> str:
    fitted: list[str] = []
    used = 0
    for char in label:
        width = _char_units(char)
        if used + width > max_units or len(fitted) + 1 > max_chars:
            break
        fitted.append(char)
        used += width
    return "".join(fitted)


def _line_fits(label: str) -> bool:
    return len(label) <= MAX_LABEL_CHARS and _label_units(label) <= MAX_LABEL_UNITS


def wrap_node_label(label: str) -> list[str]:
    """Return one or two lines that stay inside the node box."""
    if _line_fits(label):
        return [label]
    prefix = _take_prefix(label, MAX_LABEL_CHARS, MAX_LABEL_UNITS)
    break_at = max(prefix.rfind(" "), prefix.rfind(":"))
    if break_at >= 0:
        line1 = label[: break_at + 1].rstrip()
        rest = label[break_at + 1 :].lstrip()
    else:
        line1 = prefix
        rest = label[len(prefix) :]
    if not rest:
        return [line1]
    if _line_fits(rest):
        return [line1, rest]
    budget = MAX_LABEL_UNITS - _char_units("…")
    second = _take_prefix(rest, MAX_LABEL_CHARS - 1, budget) + "…"
    return [line1, second]


def fit_node_label(label: str) -> str:
    """Return a label that stays inside the node box, wrapping onto two lines."""
    return "\n".join(wrap_node_label(label))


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


def _edge_geometry(
    source_xy: tuple[int, int],
    target_xy: tuple[int, int],
    source_col: int,
    target_col: int,
    lane_y: int,
) -> dict:
    sx, sy = source_xy
    tx, ty = target_xy
    source_mid = sy + NODE_HEIGHT // 2
    target_mid = ty + NODE_HEIGHT // 2
    skip = abs(target_col - source_col) > 1
    forward = target_col > source_col
    if forward:
        x1 = sx + NODE_WIDTH
        x2 = tx
    else:
        x1 = sx
        x2 = tx + NODE_WIDTH
    points = ""
    if skip:
        outbound = x1 + (COL_GAP // 2 if forward else -(COL_GAP // 2))
        inbound = x2 - (COL_GAP // 2 if forward else -(COL_GAP // 2))
        points = (
            f"{x1},{source_mid} {outbound},{source_mid} {outbound},{lane_y} "
            f"{inbound},{lane_y} {inbound},{target_mid} {x2},{target_mid}"
        )
    path = ""
    if points:
        first, *rest = points.split()
        path = (
            "M "
            + first.replace(",", " ")
            + "".join(" L " + pair.replace(",", " ") for pair in rest)
        )
    return {
        "x1": x1,
        "y1": source_mid,
        "x2": x2,
        "y2": target_mid,
        "points": points,
        "path": path,
    }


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
            lines = wrap_node_label(labels[key])
            nodes.append(
                {
                    "key": key,
                    "label": labels[key],
                    "display_label": "\n".join(lines),
                    "display_line1": lines[0],
                    "display_line2": lines[1] if len(lines) > 1 else "",
                    "node_type": types[key],
                    "x": x,
                    "y": y,
                }
            )

    node_bottom = PAD + max_rows * NODE_HEIGHT + max(max_rows - 1, 0) * ROW_GAP
    lane_y = node_bottom + ROUTE_LANE
    edges: list[dict] = []
    routed = False
    for edge_id, source, target in edge_rows:
        geometry = _edge_geometry(
            positions[source],
            positions[target],
            column_of[source],
            column_of[target],
            lane_y,
        )
        if geometry["points"]:
            routed = True
        edges.append(
            {
                "id": edge_id,
                "source": source,
                "target": target,
                **geometry,
            }
        )

    width = PAD * 2 + (max_col + 1) * NODE_WIDTH + max_col * COL_GAP
    height = node_bottom + PAD + (ROUTE_LANE + PAD if routed else 0)
    for node in nodes:
        node["canvas_width"] = width
        node["canvas_height"] = height
    return nodes, edges


def graph_canvas_size(nodes: list[dict]) -> tuple[int, int]:
    if not nodes:
        return 0, 0
    return int(nodes[0]["canvas_width"]), int(nodes[0]["canvas_height"])
