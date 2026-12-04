"""Lineage page: loads first, then the transforms that read them."""

import reflex as rx

from datanika.ui.components.layout import page_layout
from datanika.ui.state.i18n_state import I18nState
from datanika.ui.state.lineage_state import LineageState

_t = I18nState.translations


def _kind_label(kind):
    return rx.cond(kind == "load", _t["lineage.node.load"], _t["lineage.node.transform"])


def _node_card(node) -> rx.Component:
    return rx.card(
        rx.hstack(
            rx.badge(_kind_label(node.kind)),
            rx.text(node.name, weight="bold"),
            spacing="2",
            align="center",
        ),
        on_click=LineageState.select_node(node.key),
        cursor="pointer",
        width="100%",
    )


def _detail() -> rx.Component:
    return rx.cond(
        LineageState.selected_key != "",
        rx.card(
            rx.vstack(
                rx.text(_t["lineage.field.name"], weight="bold", size="2"),
                rx.text(LineageState.selected_name, size="2"),
                rx.text(_t["lineage.field.relation"], weight="bold", size="2"),
                rx.text(LineageState.selected_relation, size="2"),
                rx.text(_t["lineage.field.schema"], weight="bold", size="2"),
                rx.text(LineageState.selected_schema, size="2"),
                rx.text(_t["lineage.field.materialization"], weight="bold", size="2"),
                rx.text(LineageState.selected_materialization, size="2"),
                rx.text(_t["lineage.field.downstream"], weight="bold", size="2"),
                rx.foreach(
                    LineageState.selected_downstream,
                    lambda name: rx.text(name, size="2"),
                ),
                spacing="1",
                align="start",
                width="100%",
            ),
            width="100%",
        ),
        rx.fragment(),
    )


def lineage_page() -> rx.Component:
    return page_layout(
        rx.cond(
            LineageState.is_empty,
            rx.card(rx.text(_t["lineage.empty"], size="2"), width="100%"),
            rx.vstack(
                rx.foreach(LineageState.nodes, _node_card),
                rx.foreach(LineageState.edge_labels, lambda label: rx.text(label, size="2")),
                _detail(),
                spacing="3",
                width="100%",
            ),
        ),
        title=_t["lineage.heading"],
    )
