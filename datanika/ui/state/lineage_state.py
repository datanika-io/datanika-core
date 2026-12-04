"""Lineage page state. Reads the stored graph and the loads already saved."""

from pydantic import BaseModel

from datanika.services.lineage_service import downstream_of, edge_labels, read_lineage
from datanika.ui.state.base_state import BaseState, get_sync_session


class LineageNodeItem(BaseModel):
    key: str = ""
    kind: str = ""
    name: str = ""
    relation: str = ""
    schema_name: str = ""
    materialization: str = ""
    downstream: list[str] = []


class LineageState(BaseState):
    nodes: list[LineageNodeItem] = []
    edge_labels: list[str] = []
    is_empty: bool = True
    selected_key: str = ""
    selected_name: str = ""
    selected_relation: str = ""
    selected_schema: str = ""
    selected_materialization: str = ""
    selected_downstream: list[str] = []

    def select_node(self, key: str):
        self.selected_key = key
        for node in self.nodes:
            if node.key == key:
                self.selected_name = node.name
                self.selected_relation = node.relation
                self.selected_schema = node.schema_name
                self.selected_materialization = node.materialization
                self.selected_downstream = list(node.downstream)
                return
        self.selected_name = ""
        self.selected_relation = ""
        self.selected_schema = ""
        self.selected_materialization = ""
        self.selected_downstream = []

    async def load_lineage(self):
        self.selected_key = ""
        self.selected_name = ""
        self.selected_relation = ""
        self.selected_schema = ""
        self.selected_materialization = ""
        self.selected_downstream = []
        org_id = await self._get_org_id()
        if not org_id:
            self.nodes = []
            self.edge_labels = []
            self.is_empty = True
            return
        with get_sync_session() as session:
            rows = read_lineage(session, org_id)
            drawn = [row for row in rows if row.kind != "source"]
            self.nodes = [
                LineageNodeItem(
                    key=row.node_key,
                    kind=row.kind,
                    name=row.name,
                    relation=row.relation or "",
                    schema_name=row.schema_name or "",
                    materialization=row.materialization or "",
                    downstream=downstream_of(session, org_id, row.node_key),
                )
                for row in drawn
            ]
            self.edge_labels = edge_labels(session, org_id)
            self.is_empty = len(rows) == 0
