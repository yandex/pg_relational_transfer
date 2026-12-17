from src.data_structures.data_node import DataNode
from src.data_structures.table_graph import RelationEdge


class DataGraphRule:
    def __init__(self, table: str, where: str, **_):
        self._table = table
        self._where = where

    def enrich_query(self, query: str, **_) -> str:
        raise NotImplementedError

    def enrich_query_batch(self, query: str, **_) -> str:
        raise NotImplementedError


class NoEnterDataGraphRule(DataGraphRule):
    def enrich_query(self, query: str, **_) -> str:
        return query + f" AND NOT {self._where}"

    def enrich_query_batch(self, query: str, **_) -> str:
        return self.enrich_query(query)


class NoExitDataGraphRule(DataGraphRule):
    def enrich_query(self, query: str, node: DataNode, edge: RelationEdge, **_) -> str:
        return query + f" AND NOT EXISTS(SELECT 1 FROM {edge.source_table} WHERE ctid='{node.ctid}' AND {self._where})"

    def enrich_query_batch(self, query: str, edge: RelationEdge, **_) -> str:
        source_key = ", ".join(edge.source_key)
        target_key = ", ".join(edge.target_key)

        return (
            query
            + f"""
            AND ({target_key}) IN (
                SELECT ({source_key}) FROM {edge.source_table} AS source
                JOIN pairs ON source.ctid = pairs.ctid AND source.tableoid = pairs.tableoid
                WHERE NOT ({self._where})
            )
            """
        )