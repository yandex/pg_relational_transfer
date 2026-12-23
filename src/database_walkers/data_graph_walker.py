import asyncio
from collections.abc import Callable, Iterable
from logging import getLogger

import sqlalchemy as sa

from src.common.enums import IsolationLevel
from src.config import settings
from src.data_structures.data_node import DataNode
from src.data_structures.table_graph import (
    RelationEdge,
    TableGraph,
    build_table_graph_from_tables,
)
from src.database import metadata_utils
from src.database.connectors import AsyncDatabaseConnector
from src.database.connectors.sync_connector import SyncDatabaseConnector
from src.database_walkers.table_tree_walker import DataBatchCtidTableoid
from src.graph_rules import GraphRuleManager
from src.node_keepers.node_keeper import NodeIdKeeper
from src.node_keepers.node_queue import NodeQueue, TableNodeQueue
from src.utils.database_config import DatabaseConfig
from src.utils.timer import timer
from src.utils.sql_ident import quote_ident, quote_idents

logger = getLogger("DATA_GRAPH_WALKER")


class DataGraphWalker:
    """The algorithm runs the BFS through the data graph, starting from the initial data"""

    def __init__(
            self,
            source_db_config: DatabaseConfig,
            graph_rule_manager: GraphRuleManager,
            data_sending_callback: Callable,
            batch_mode: bool = False,
            source_metadata: sa.MetaData | None = None,
    ):
        self.database_connector = AsyncDatabaseConnector(database_dsn=source_db_config.dsn)

        self._graph_rule_manager = graph_rule_manager
        self._data_sending_callback = data_sending_callback

        self.batch_mode = batch_mode
        self.batch_size = settings.BATCH_SIZE

        if source_metadata is None:
            with SyncDatabaseConnector(database_dsn=source_db_config.dsn) as sync_database_connector:
                source_metadata = metadata_utils.get_reflected_metadata(database_connector=sync_database_connector)

        self._database_tables = metadata_utils.get_tables_from_metadata(source_metadata)

    async def start_walk(self):
        if self.batch_mode:
            await self._run_bfs_for_data_graph_batched()
        else:
            await self._run_bfs_for_data_graph()

    async def _build_graph_of_tables(self) -> TableGraph:
        graph_of_tables = build_table_graph_from_tables(
            database_tables=self._database_tables, extract_table_function=lambda table: table.name
        )
        graph_of_tables = graph_of_tables + graph_of_tables.get_inverse()  # делаем двунаправленный граф
        graph_of_tables = self._graph_rule_manager.table_graph_rules.update_graph(graph_of_tables)

        empty_tables = await self._find_empty_tables({edge.target_table for edge in graph_of_tables.edges()})
        if empty_tables:
            logger.info("Skipping %d empty tables", len(empty_tables))
            logger.debug("Empty tables: %s", ", ".join(sorted(empty_tables)))
            graph_of_tables = graph_of_tables.remove_edges_to(empty_tables)

        logger.debug("graph_of_tables: %s", graph_of_tables)
        return graph_of_tables

    async def _find_empty_tables(self, tables: Iterable[str]) -> set[str]:
        sorted_tables = sorted(tables)
        if not sorted_tables:
            return set()

        query = " UNION ALL ".join(
            f"SELECT {index} AS idx WHERE NOT EXISTS (SELECT 1 FROM {quote_ident(table)})"
            for index, table in enumerate(sorted_tables)
        )
        async with await self.database_connector.connect() as conn:
            rows = await self.database_connector.execute(conn, query)

        return {sorted_tables[int(row["idx"])] for row in rows}

    async def _find_start_nodes(self) -> list[DataNode]:
        start_nodes: list[DataNode] = []

        async def initial_select(_table: str):
            async with await self.database_connector.connect() as conn:
                condition = self._graph_rule_manager.source_rules.get_where_condition(_table)
                query = f"SELECT ctid, tableoid FROM {quote_ident(_table)} WHERE {condition}"
                ids = await self.database_connector.execute(connection=conn, query=query)
                for ctid, tableoid in ids:
                    start_nodes.append(DataNode(_table, ctid, tableoid))

        async with asyncio.TaskGroup() as tg:
            for table in self._graph_rule_manager.source_rules.tables:
                tg.create_task(initial_select(table))

        return start_nodes

    async def _find_next_nodes(self, cur_node: DataNode, graph_of_tables: TableGraph) -> list[DataNode]:
        next_nodes: list[DataNode] = []

        async def select_next_nodes(_ref_node: RelationEdge):
            async with await self.database_connector.connect() as conn:
                target_table = quote_ident(_ref_node.target_table)
                source_table = quote_ident(_ref_node.source_table)
                target_key = quote_idents(_ref_node.target_key)
                source_key = quote_idents(_ref_node.source_key)
                select_next_ctid_query = f"""
                SELECT ctid, tableoid FROM {target_table}
                    WHERE ({target_key}) = (
                        SELECT {source_key} FROM {source_table}
                            WHERE ctid = '{cur_node.ctid}' AND tableoid = '{cur_node.tableoid}'
                    )
                """

                select_next_ctid_query = self._graph_rule_manager.data_graph_rules.enrich_query(
                    query=select_next_ctid_query,
                    node=cur_node,
                    edge=_ref_node,
                )

                next_ids = await self.database_connector.execute(connection=conn, query=select_next_ctid_query)
                for next_ctid, next_tableoid in next_ids:
                    next_nodes.append(DataNode(_ref_node.target_table, next_ctid, next_tableoid))

        async with asyncio.TaskGroup() as tg:
            for ref_node in graph_of_tables[cur_node.table]:
                tg.create_task(select_next_nodes(ref_node))

        return next_nodes

    async def _find_next_nodes_batched(
            self,
            batch: DataBatchCtidTableoid,
            graph_of_tables: TableGraph
    ) -> list[DataNode]:
        next_nodes: list[DataNode] = []
        ctid_list = [key[0] for key in batch.keys]
        tableoid_list = [key[1] for key in batch.keys]

        async def select_next_nodes(_ref_node: RelationEdge):
            async with await self.database_connector.connect() as conn:
                target_table = quote_ident(_ref_node.target_table)
                source_table = quote_ident(_ref_node.source_table)
                target_key = quote_idents(_ref_node.target_key)
                source_key = quote_idents(_ref_node.source_key)

                source_query = f"""
                    SELECT {source_key} FROM {source_table}
                    JOIN pairs ON {source_table}.ctid = pairs.ctid AND {source_table}.tableoid = pairs.tableoid
                    WHERE TRUE
                """
                source_query = self._graph_rule_manager.data_graph_rules.enrich_source_query_batch(
                    query=source_query,
                    edge=_ref_node
                )
                select_next_ctid_query = f"""
                    WITH pairs (ctid, tableoid) AS (
                        SELECT * FROM unnest($1::tid[], $2::oid[])
                    )
                    SELECT ctid, tableoid FROM {target_table}
                    WHERE ({target_key}) IN ({source_query})
                """
                select_next_ctid_query = self._graph_rule_manager.data_graph_rules.enrich_query_batch(
                    query=select_next_ctid_query,
                    edge=_ref_node,
                )
                next_ids = await self.database_connector.execute(
                    conn,
                    select_next_ctid_query,
                    ctid_list,
                    tableoid_list
                )
                for next_ctid, next_tableoid in next_ids:
                    next_nodes.append(DataNode(_ref_node.target_table, next_ctid, next_tableoid))

        async with asyncio.TaskGroup() as tg:
            for ref_node in graph_of_tables[batch.table]:
                tg.create_task(select_next_nodes(ref_node))
        return next_nodes

    @timer
    async def _run_bfs_for_data_graph_batched(self) -> None:
        logger.debug("start session...")
        await self.database_connector.begin(IsolationLevel.REPEATABLE_READ, readonly=True)
        graph_of_tables = await self._build_graph_of_tables()

        logger.debug("find start nodes...")
        start_nodes: list[DataNode] = await self._find_start_nodes()
        logger.debug("start nodes: %s", ", ".join(map(str, start_nodes)))
        nodes_visited = NodeIdKeeper(start_nodes)
        node_queue = TableNodeQueue(start_nodes)
        logger.debug("start of the main loop")

        while node_queue:
            cur_nodes: list[DataNode] = node_queue.pop_batch(self.batch_size)
            batch = DataBatchCtidTableoid(
                table=cur_nodes[0].table,
                keys={(node.ctid, node.tableoid) for node in cur_nodes},
            )
            logger.debug("batch: %s, %d nodes", batch.table, len(cur_nodes))
            self._data_sending_callback(batch=batch)

            for next_node in await self._find_next_nodes_batched(batch=batch, graph_of_tables=graph_of_tables):
                if next_node not in nodes_visited:
                    nodes_visited.add(next_node)
                    node_queue.append(next_node)

            logger.debug("queue: %s", node_queue)

        logger.debug("end of the main loop")
        await self.database_connector.close()

    @timer
    async def _run_bfs_for_data_graph(self) -> None:
        logger.debug("start session...")
        await self.database_connector.begin(IsolationLevel.REPEATABLE_READ, readonly=True)
        graph_of_tables = await self._build_graph_of_tables()

        logger.debug("find start nodes...")
        start_nodes: list[DataNode] = await self._find_start_nodes()
        logger.debug("start nodes: %s", ", ".join(map(str, start_nodes)))
        nodes_visited: NodeIdKeeper = NodeIdKeeper(start_nodes)
        node_queue: NodeQueue = NodeQueue(start_nodes)
        logger.debug("start of the main loop...")
        while node_queue:
            logger.debug("start of the iteration...")
            cur_node: DataNode = node_queue.popleft()
            logger.debug("current node: %s", cur_node)
            logger.debug("push for copy...")
            self._data_sending_callback(node=cur_node)
            logger.debug("find next nodes...")
            for next_node in await self._find_next_nodes(cur_node=cur_node, graph_of_tables=graph_of_tables):
                logger.debug("next node: %s", next_node)
                if next_node not in nodes_visited:
                    logger.debug("new node!")
                    nodes_visited.add(next_node)
                    node_queue.append(next_node)
            logger.debug("end of the iteration\nnodes_visited: %s\nnode_queue: %s", nodes_visited, node_queue)
        logger.debug("end of the main loop")
        await self.database_connector.close()
