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
