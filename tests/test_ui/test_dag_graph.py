"""The /dag page shows the saved dependency graph as nodes and directed edges.

A page that still renders only the add form and the edges table fails these
tests. The add and remove controls stay on the page so a saved edge can still
be created and deleted.
"""

from __future__ import annotations

import inspect

from datanika.ui.pages import dag as dag_page_module


def test_dag_page_renders_nodes_and_directed_edges_not_only_form_and_table():
    source = inspect.getsource(dag_page_module.dag_page)
    assert "dependency_graph()" in source, (
        "/dag still renders only the add form and the edges table"
    )
    graph = inspect.getsource(dag_page_module.dependency_graph)
    module = inspect.getsource(dag_page_module)
    assert 'id="dag-graph"' in graph
    assert "DagState.graph_nodes" in graph
    assert "DagState.graph_edges" in graph
    assert "dag-graph-node" in module
    assert "dag-graph-edge" in module
    assert "marker-end" in module


def test_dag_page_keeps_the_add_and_remove_controls():
    source = inspect.getsource(dag_page_module.dag_page)
    assert "add_dependency_form()" in source
    assert "dependency_table()" in source
    form = inspect.getsource(dag_page_module.add_dependency_form)
    assert 'id="dag-upstream-input"' in form
    assert 'id="dag-downstream-input"' in form
    table = inspect.getsource(dag_page_module.dependency_table)
    assert "DagState.remove_dependency" in inspect.getsource(
        dag_page_module._remove_dependency_dialog
    )
    assert "AuthState.can_delete" in table


def test_layout_places_each_downstream_node_to_the_right_of_its_upstream():
    from datanika.ui.dag_layout import layout_dependency_graph

    nodes, edges = layout_dependency_graph(
        [
            {
                "id": 1,
                "upstream_type": "upload",
                "upstream_id": 10,
                "upstream_name": "upload: orders",
                "downstream_type": "transformation",
                "downstream_id": 20,
                "downstream_name": "transformation: orders_x10",
            },
            {
                "id": 2,
                "upstream_type": "transformation",
                "upstream_id": 20,
                "upstream_name": "transformation: orders_x10",
                "downstream_type": "pipeline",
                "downstream_id": 30,
                "downstream_name": "pipeline: nightly",
            },
        ]
    )
    by_key = {n["key"]: n for n in nodes}
    assert set(by_key) == {"upload:10", "transformation:20", "pipeline:30"}
    assert by_key["upload:10"]["x"] < by_key["transformation:20"]["x"]
    assert by_key["transformation:20"]["x"] < by_key["pipeline:30"]["x"]
    assert len(edges) == 2
    for edge in edges:
        assert edge["x1"] < edge["x2"], "a directed edge must point toward the downstream node"
        assert edge["source"] in by_key
        assert edge["target"] in by_key


def test_layout_of_no_saved_edges_has_no_nodes_and_no_edges():
    from datanika.ui.dag_layout import layout_dependency_graph

    nodes, edges = layout_dependency_graph([])
    assert nodes == []
    assert edges == []


def test_layout_keeps_a_cycle_and_its_downstream_node_in_later_columns():
    from datanika.ui.dag_layout import layout_dependency_graph

    nodes, _edges = layout_dependency_graph(
        [
            {
                "id": 1,
                "upstream_type": "transformation",
                "upstream_id": 1,
                "upstream_name": "transformation: a",
                "downstream_type": "transformation",
                "downstream_id": 2,
                "downstream_name": "transformation: b",
            },
            {
                "id": 2,
                "upstream_type": "transformation",
                "upstream_id": 2,
                "upstream_name": "transformation: b",
                "downstream_type": "transformation",
                "downstream_id": 1,
                "downstream_name": "transformation: a",
            },
            {
                "id": 3,
                "upstream_type": "transformation",
                "upstream_id": 2,
                "upstream_name": "transformation: b",
                "downstream_type": "pipeline",
                "downstream_id": 3,
                "downstream_name": "pipeline: after",
            },
        ]
    )
    by_key = {n["key"]: n for n in nodes}
    xs = {by_key["transformation:1"]["x"], by_key["transformation:2"]["x"]}
    assert len(xs) == 2, "cycle members must not share one leftover column"
    cycle_right = max(xs)
    assert by_key["pipeline:3"]["x"] > cycle_right, (
        "a node that only depends on a cycle must sit to the right of that cycle"
    )


def test_dim_customers_node_name_is_fully_readable():
    """QA saw `transformation: dim_customers` clipped to `transformation: dim_cu...`."""
    from datanika.ui.dag_layout import fit_node_label, layout_dependency_graph

    name = "transformation: dim_customers"
    fitted = fit_node_label(name)
    visible = fitted.replace("\n", " ")
    assert visible == name
    assert "…" not in fitted
    assert fitted != "transformation: dim_cu..."
    nodes, _edges = layout_dependency_graph(
        [
            {
                "id": 1,
                "upstream_type": "upload",
                "upstream_id": 10,
                "upstream_name": "upload: orders",
                "downstream_type": "transformation",
                "downstream_id": 20,
                "downstream_name": name,
            }
        ]
    )
    node = next(n for n in nodes if n["key"] == "transformation:20")
    drawn = node["display_label"].replace("\n", " ")
    assert drawn == name
    assert "…" not in node["display_label"]
    page = inspect.getsource(dag_page_module._graph_node)
    assert "display_line1" in page
    assert "display_line2" in page
    assert "tspan" in page


def test_layout_fits_a_long_prefixed_label_inside_the_node():
    from datanika.ui.dag_layout import NODE_WIDTH, layout_dependency_graph

    long_name = "transformation: " + ("orders_daily_snapshot_" * 4)
    nodes, _edges = layout_dependency_graph(
        [
            {
                "id": 1,
                "upstream_type": "upload",
                "upstream_id": 10,
                "upstream_name": "upload: orders",
                "downstream_type": "transformation",
                "downstream_id": 20,
                "downstream_name": long_name,
            }
        ]
    )
    node = next(n for n in nodes if n["key"] == "transformation:20")
    assert node["label"] == long_name
    assert node["display_label"] != long_name
    assert node["display_label"].endswith("…")
    visible = node["display_label"].replace("\n", "")
    assert len(visible) < len(long_name)
    # 13px labels average under 8px per character; each fitted line must stay
    # inside the box after the 12px inset on each side.
    longest = max(len(line) for line in node["display_label"].split("\n"))
    assert longest * 8 <= NODE_WIDTH - 24


def test_graph_labels_stay_ltr_inside_the_node():
    module = inspect.getsource(dag_page_module)
    graph = inspect.getsource(dag_page_module.dependency_graph)
    node = inspect.getsource(dag_page_module._graph_node)
    assert "data-ltr" in graph
    assert "display_line1" in node
    assert 'direction="ltr"' in node or "direction: ltr" in module


def _cycle_rows_with_skip_edge() -> list[dict]:
    return [
        {
            "id": 1,
            "upstream_type": "transformation",
            "upstream_id": 1,
            "upstream_name": "transformation: a",
            "downstream_type": "transformation",
            "downstream_id": 2,
            "downstream_name": "transformation: b",
        },
        {
            "id": 2,
            "upstream_type": "transformation",
            "upstream_id": 2,
            "upstream_name": "transformation: b",
            "downstream_type": "transformation",
            "downstream_id": 1,
            "downstream_name": "transformation: a",
        },
        {
            "id": 3,
            "upstream_type": "transformation",
            "upstream_id": 1,
            "upstream_name": "transformation: a",
            "downstream_type": "pipeline",
            "downstream_id": 3,
            "downstream_name": "pipeline: after",
        },
    ]


def test_cycle_back_edge_lands_on_the_target_facing_the_source():
    from datanika.ui.dag_layout import NODE_WIDTH, layout_dependency_graph

    nodes, edges = layout_dependency_graph(_cycle_rows_with_skip_edge())
    by_key = {n["key"]: n for n in nodes}
    back = next(
        edge
        for edge in edges
        if edge["source"] == "transformation:2" and edge["target"] == "transformation:1"
    )
    source = by_key["transformation:2"]
    target = by_key["transformation:1"]
    assert target["x"] < source["x"]
    assert back["x1"] == source["x"], (
        "a back edge must leave the source on the side facing the target"
    )
    assert back["x2"] == target["x"] + NODE_WIDTH, (
        "a back edge must arrive on the target side facing the source"
    )


def test_skip_column_edge_does_not_run_through_the_intervening_node():
    from datanika.ui.dag_layout import NODE_HEIGHT, layout_dependency_graph

    nodes, edges = layout_dependency_graph(_cycle_rows_with_skip_edge())
    by_key = {n["key"]: n for n in nodes}
    skip = next(
        edge
        for edge in edges
        if edge["source"] == "transformation:1" and edge["target"] == "pipeline:3"
    )
    intervening = by_key["transformation:2"]
    points = skip.get("points") or ""
    assert points, "an edge that skips a column must route around the intervening node"
    ys = [int(pair.split(",")[1]) for pair in points.split()]
    top = intervening["y"]
    bottom = intervening["y"] + NODE_HEIGHT
    assert any(y < top or y > bottom for y in ys), (
        "the routed edge must leave the intervening node box"
    )


def test_wide_glyphs_do_not_keep_a_full_width_label():
    from datanika.ui.dag_layout import NODE_WIDTH, fit_node_label, layout_dependency_graph

    wide = "pipeline: " + ("汉" * 14)
    assert len(wide) == 24
    fitted = fit_node_label(wide)
    assert fitted != wide
    assert fitted.endswith("…")
    nodes, _edges = layout_dependency_graph(
        [
            {
                "id": 1,
                "upstream_type": "upload",
                "upstream_id": 10,
                "upstream_name": "upload: orders",
                "downstream_type": "pipeline",
                "downstream_id": 30,
                "downstream_name": wide,
            }
        ]
    )
    node = next(n for n in nodes if n["key"] == "pipeline:30")
    assert node["display_label"] != wide
    graph = inspect.getsource(dag_page_module.dependency_graph)
    drawn = inspect.getsource(dag_page_module._graph_node)
    assert "clipPath" in graph or "clip-path" in drawn or "clip_path" in drawn
    assert NODE_WIDTH == 220


def test_truncated_node_keeps_the_full_label_available():
    node = inspect.getsource(dag_page_module._graph_node)
    assert "node.label" in node
    assert "title" in node or "aria-label" in node
