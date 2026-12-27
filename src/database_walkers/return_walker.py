import asyncio
from abc import abstractmethod
from collections.abc import Callable, Iterable
from logging import getLogger
from types import CoroutineType
from typing import Any
from enum import Enum, StrEnum
from src.config import settings

import sqlalchemy as sa
from psycopg2.extensions import ISOLATION_LEVEL_REPEATABLE_READ
from sqlalchemy.dialects import postgresql

from src.data_structures.table_graph import (
    RelationEdge,
    TableGraph,
    build_table_graph_from_tables,
)
from src.common.enums import IsolationLevel
from src.graph_rules import GraphRuleManager
from src.utils.database_config import DatabaseConfig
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

logger = getLogger("RETURN_WALKER")


class WorkSchema(StrEnum):
    VISITED  = 'visited'
    FRONTIER = 'frontier'
    NEXT     = 'next'


class ReturnWalker:
    def __init__(
            self,
            source_db_config: DatabaseConfig,
            graph_rule_manager: GraphRuleManager,
            data_sending_callback: Callable | None = None,
            source_metadata: sa.MetaData | None = None,
            **_,
    ):
        self.database_connector = AsyncDatabaseConnector(database_dsn=source_db_config.dsn)
        self._graph_rule_manager = graph_rule_manager
        self._data_sending_callback = data_sending_callback
        self._connection = None

        if source_metadata is None:
            with SyncDatabaseConnector(database_dsn=source_db_config.dsn) as sync_database_connector:
                source_metadata = metadata_utils.get_reflected_metadata(database_connector=sync_database_connector)

        self._database_tables = metadata_utils.get_tables_from_metadata(source_metadata)
        self._work_tables = [table.name for table in self._database_tables.values() if table.primary_key.columns]

        self._visited_count: dict[str, int] = {}
        self._frontier_count: dict[str, int] = {}
        self._next_count: dict[str, int] = {}

        self.progress = {
            "cycle": 0,
            "processed_in_cycle": 0,
            "new_in_cycle": 0,
            "processed_total": 0,
            "visited_total": 0
        }

    async def start_walk(self) -> None:
        await self.database_connector.begin(IsolationLevel.REPEATABLE_READ, readonly=False)
        try:
            await self._run_bfs()
            await self.database_connector.commit()
        except Exception as e:
            await self.database_connector.rollback()
            raise
        finally:
            await self.database_connector.close()


    @timer
    async def _run_bfs(self) -> None:
        logger.info("graph building start")
        graph_of_tables = self._build_graph()
        logger.info("graph building complete")
        conn_wrapper = await self.database_connector.connect()
        self._connection = conn_wrapper.connection
        try:
            logger.info("create unlogged work tables")
            await self._create_work_tables()

            self._frontier_count = {}
            self._visited_count = {}
            self._next_count = {}
            logger.info("insert start keys")
            start_count = await self._insert_start_keys()
            self.progress['visited_total'] = start_count
            logger.info('start keys inserted: %s', start_count)

            cycle = 0
            while self._frontier_count:
                processed_in_cycle = sum(self._frontier_count.values())
                cycle += 1
                self.progress['cycle'] = cycle
                self.progress['processed_in_cycle'] = processed_in_cycle
                self.progress['visited_total'] = sum(self._visited_count.values())
                logger.info(
                    'cycle %s, start: processing %s rows, frontier=%s, visited_total=%s',
                    self.progress['cycle'],
                    self.progress['new_in_cycle'],
                    self._format_count(self._frontier_count),
                    self.progress['visited_total']
                )
                self._next_count = {}
                await self._expand_frontier(graph_of_tables)
                new_in_cycle = sum(self._next_count.values())
                self.progress['new_in_cycle'] = sum(self._next_count.values())
                self.progress['processed_total'] += self.progress['processed_in_cycle']
                self.progress['visited_total'] = sum(self._visited_count.values())
                logger.info(
                    "cycle done: processed=%s, new=%s, processed_total=%s, visited_total=%s, next=%s",
                    self.progress['processed_in_cycle'],
                    self.progress['new_in_cycle'],
                    self.progress['processed_total'],
                    self.progress['visited_total'],
                    self._format_count(self._next_count)
                )
                await self._promote_next_to_frontier()
        finally:
            await conn_wrapper.release()
            self._connection = None

    @timer
    async def _transfer_graph(self) -> None:
        pass

    def _build_graph(self):
        graph_of_tables = build_table_graph_from_tables(
            database_tables=self._database_tables,
            extract_table_function=lambda table: table.name,
        )
        graph_of_tables = graph_of_tables + graph_of_tables.get_inverse()
        graph_of_tables = self._graph_rule_manager.table_graph_rules.update_graph(graph_of_tables)
        logger.debug("graph of tables: %s", graph_of_tables)
        return graph_of_tables

    async def _create_work_tables(self) -> None:
        statements = []
        for schema_name in {WorkSchema.VISITED, WorkSchema.FRONTIER, WorkSchema.NEXT}:
            statements.append(f"DROP SCHEMA IF EXISTS {schema_name} CASCADE")
            statements.append(f"CREATE SCHEMA {schema_name}")

            for table_name in self._work_tables:
                pk_columns = self._pk_columns(table_name)
                column_defs = ', '.join(
                    f"{quote_ident(column.name)} {column.type.compile(dialect=postgresql.dialect())}"
                    for column in pk_columns
                )
                pk_sql = quote_idents(tuple(column.name for column in pk_columns))
                table_sql = self._work_table(schema_name, table_name)
                statements.append(
                    f"""
                    CREATE UNLOGGED TABLE {table_sql} (
                        {column_defs},
                        PRIMARY KEY ({pk_sql})
                    )
                    """
                )
        await self._execute_many(';\n'.join(statements))

    async def _insert_start_keys(self) -> int:
        inserted_total = 0
        for table_name in self._graph_rule_manager.source_rules.tables:
            self._ensure_work_table(table_name)
            pk_columns = self._pk_names(table_name)
            pk_sql = quote_idents(pk_columns)
            source_table = self._source_table(table_name)
            condition = self._graph_rule_manager.source_rules.get_where_condition(table_name)
            visited_table = self._work_table('visited', table_name)
            frontier_table = self._work_table('frontier', table_name)

            rows = await self._execute(
                f"""
                WITH inserted AS (
                    INSERT INTO {visited_table} ({pk_sql})
                    SELECT {pk_sql}
                    FROM {source_table}
                    WHERE {condition}
                    ON CONFLICT DO NOTHING
                    RETURNING {pk_sql}
                ),
                into_frontier AS (
                    INSERT INTO {frontier_table} ({pk_sql})
                    SELECT {pk_sql} FROM inserted
                    RETURNING {pk_sql}
                )
                SELECT count(*) AS cnt FROM into_frontier;
                """
            )
            inserted_total += int(rows[0]['cnt'])
            count = int(rows[0]['cnt'])
            if count > 0:
                self._frontier_count[table_name] = (
                    self._frontier_count.get(table_name, 0) + count
                )
                self._visited_count[table_name] = (
                    self._visited_count.get(table_name, 0) + count
                )
            logger.info("start table %s: %s rows", table_name, count)
        return inserted_total

    async def _expand_frontier(self, graph_of_tables: TableGraph) -> None:
        for table_name, frontier_count in self._frontier_count.items():
            if frontier_count == 0:
                continue

            for edge in graph_of_tables[table_name]:
                new_rows = await self._expand_edge(edge)
                logger.debug("cycle: %s, edge: %s, new_rows: %s", self.progress['cycle'], edge, new_rows)

    """
    От таблицы(записи) берет исходящее ребо.
    По этому ребру ищутся следующие вершины(записи).
    Найденные вершины инсертятся в visited таблицу. 
    """
    async def _expand_edge(self, edge: RelationEdge) -> int:
        self._ensure_work_table(edge.source_table)
        self._ensure_work_table(edge.target_table)

        target_pk = self._pk_names(edge.target_table)
        target_pk_sql = quote_idents(target_pk)
        source_pk = self._pk_names(edge.source_table)
        source_pk_sql = quote_idents(source_pk)

        join_pk =  ' AND '.join(f"src.{quote_ident(column)} = fr.{(quote_ident(column))}" for column in source_pk)
        source_key_sql = quote_idents(edge.source_key)
        target_key_sql = quote_idents(edge.target_key)
        # Найти следующие вершины
        source_filter = f"""
        SELECT {source_key_sql}
        FROM {self._source_table(edge.source_table)} AS src
        WHERE EXISTS (
            SELECT 1
            FROM {self._work_table('frontier', edge.source_table)} AS fr
            WHERE {join_pk}
        )
        """
        source_filter = self._graph_rule_manager.data_graph_rules.enrich_source_query_batch(
            query=source_filter,
            edge=edge
        )
        candidate_query = f"""
        SELECT DISTINCT {target_pk_sql}
        FROM {self._source_table(edge.target_table)} as tgt
        WHERE ({target_key_sql}) IN ({source_filter})
        """
        candidate_query = self._graph_rule_manager.data_graph_rules.enrich_query_batch(
            query=candidate_query,
            edge=edge
        )
        # Вставить следующие вершины в visited
        rows = await self._execute(
            f"""
            WITH candidates AS (
                {candidate_query}
            ),
            inserted AS (
                INSERT INTO {self._work_table('visited', edge.target_table)} ({target_pk_sql})
                SELECT {target_pk_sql} FROM candidates
                ON CONFLICT DO NOTHING
                RETURNING {target_pk_sql}
            ),
            into_next AS (
                INSERT INTO {self._work_table('next', edge.target_table)} ({target_pk_sql})
                SELECT {target_pk_sql} FROM inserted
                ON CONFLICT DO NOTHING 
                RETURNING {target_pk_sql}
            )
            SELECT COUNT(*) AS cnt FROM into_next;
            """
        )

        new_rows_count = int(rows[0]['cnt'])
        if new_rows_count > 0:
            self._next_count[edge.target_table] = (
                self._next_count.get(edge.target_table, 0) + new_rows_count
            )
            self._visited_count[edge.target_table] = (
                self._visited_count.get(edge.target_table, 0) + new_rows_count
            )
        return int(rows[0]['cnt'])

    @staticmethod
    def _format_count(counts: dict[str, int]) -> str:
        if not counts:
            return '-'
        return  ', '.join(f'{table}={count}' for table, count in counts.items())

    @staticmethod
    def _source_table(table_name: str) -> str:
        return f"{quote_ident(settings.SOURCE_SCHEMA)}.{quote_ident(table_name)}"

    @staticmethod
    def _work_table(kind: str, table_name: str) -> str:
        return f"{quote_ident(kind)}.{quote_ident(table_name)}"


    def _ensure_work_table(self, table_name: str) -> None:
        if table_name not in self._work_tables:
            raise ValueError(f"Table {table_name} does not exist")

    def _pk_columns(self, table_name: str) -> list[sa.Column]:
        table = self._database_tables[table_name]
        columns = list(table.primary_key.columns)
        if not columns:
            raise ValueError(f"Table {table_name} doesn't have primary key")
        return columns

    def _pk_names(self, table_name: str) -> tuple[str, ...]:
        return tuple(column.name for column in self._pk_columns(table_name))

    async def _execute(self, query, *args):
        return await self.database_connector.execute(self._connection, query, *args)

    async def _execute_many(self, query) -> None:
        await self.database_connector.execute_many(self._connection, query)

    async def _count_tables(self, kind: str) -> dict[str, int]:
        table_counts: dict[str, int] = {}
        for table_name in self._work_tables:
            count = await self._count_table(kind, table_name)
            if count <= 0:
                continue
            table_counts[table_name] = count
        return table_counts

    async def _count_table(self, kind: str, table_name: str):
        rows = await self._execute(f"SELECT COUNT(*) AS cnt FROM {self._work_table(kind, table_name)}")
        return int(rows[0]['cnt'])

    async def _truncate_kind(self, kind: str) -> None:
        statements = [f"TRUNCATE {self._work_table(kind, table_name)}" for table_name in self._work_tables]
        await self._execute_many(';\n'.join(statements))

    async def _promote_next_to_frontier(self) -> None:
        statements = []
        tables = set(self._frontier_count) | set(self._next_count)

        for table_name in tables:
            frontier_table = self._work_table('frontier', table_name)
            next_table = self._work_table('next', table_name)
            pk_sql = quote_idents(self._pk_names(table_name))
            if table_name in self._frontier_count:
                statements.append(f"TRUNCATE {frontier_table}")
            if table_name in self._next_count:
                statements.append(f"INSERT INTO {frontier_table} ({pk_sql}) SELECT {pk_sql} FROM {next_table}")
                statements.append(f"TRUNCATE {next_table}")
        if statements:
            await self._execute_many(';\n'.join(statements))
        self._frontier_count = dict(self._next_count)
        self._next_count = {}