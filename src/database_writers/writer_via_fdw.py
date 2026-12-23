import asyncio
from collections.abc import Coroutine
from logging import getLogger

import sqlalchemy as sa

from src.common.enums import IsolationLevel
from src.common.errors import DataWriteError
from src.config import settings
from src.data_structures.data_node import DataBatch, DataNode
from src.database import metadata_utils
from src.database.connectors import (
    AsyncDatabaseConnector,
    SyncDatabaseConnector,
)
from src.database.foreign_data_wrapper import (
    build_tableoid_map,
    connect_to_db_as_fdw,
    drop_fdw,
)
from src.utils.database_config import DatabaseConfig
from src.utils.sql_ident import quote_ident

logger = getLogger("DATA_WRITER_VIA_FDW")


class BaseDataWriterViaFDW:
    """Walker's base class, which connects to the foreign data wrapper and writes data through it"""

    def __init__(
            self,
            source_db_config: DatabaseConfig,
            target_db_config: DatabaseConfig,
            source_metadata: sa.MetaData | None = None,
    ):
        self._tasks: set[asyncio.Task] = set()
        self._write_error: BaseException | None = None

        self.database_connector = AsyncDatabaseConnector(database_dsn=target_db_config.dsn)
        self.sync_database_connector = SyncDatabaseConnector(database_dsn=target_db_config.dsn)

        logger.debug("connect to source database as FDW...")
        with self.sync_database_connector as db_connector:
            connect_to_db_as_fdw(
                target_database_connector=db_connector,
                source_db_config=source_db_config,
                target_db_config=target_db_config,
            )

        source_database_connector = SyncDatabaseConnector(database_dsn=source_db_config.dsn)
        logger.debug("build tableoid_map...")
        with source_database_connector as source_connector, self.sync_database_connector as target_connector:
            self._tableoid_map = build_tableoid_map(
                source_connector=source_connector, target_connector=target_connector
            )
            if source_metadata is None:
                source_metadata = metadata_utils.get_reflected_metadata(database_connector=source_connector)

        self._source_metadata = source_metadata

    async def __aenter__(self):
        await self.connect()
        return self

    async def __aexit__(self, exc_type, exc_val, exc_tb):
        try:
            if exc_type is not None:
                await self._cancel_pending()
            await self.wait()
        except BaseException:
            await self.database_connector.rollback()
            await self.disconnect()
            raise
        if exc_type is not None:
            await self.database_connector.rollback()
        else:
            await self.database_connector.commit()
        await self.disconnect()

    async def connect(self):
        await self.database_connector.begin(isolation_level=IsolationLevel.READ_COMMITTED, readonly=False)

    async def disconnect(self):
        with self.sync_database_connector as db_connector:
            drop_fdw(database_connector=db_connector)
        await self.database_connector.close()

    def _run_in_background(self, coroutine: Coroutine) -> None:
        if self._write_error is not None:
            # stop the walker early: the target transaction is already broken
            coroutine.close()
            raise DataWriteError from self._write_error

        task = asyncio.create_task(coroutine)
        self._tasks.add(task)
        task.add_done_callback(self._on_task_done)

    def _on_task_done(self, task: asyncio.Task) -> None:
        self._tasks.discard(task)
        if task.cancelled() or task.exception() is None:
            return

        if self._write_error is None:
            self._write_error = task.exception()

    async def _cancel_pending(self) -> None:
        for task in self._tasks:
            task.cancel()
        await asyncio.gather(*self._tasks, return_exceptions=True)

    async def wait(self) -> None:
        await asyncio.gather(*self._tasks, return_exceptions=True)
        if self._write_error is not None:
            raise DataWriteError from self._write_error


class SingleDataWriterViaFDW(BaseDataWriterViaFDW):
    def write_data(self, *args, **kwargs):
        self._run_in_background(self._write_single_data(*args, **kwargs))

    async def _write_single_data(self, node: DataNode):
        sa_table = self._source_metadata.tables[node.table]
        sa_table_quoted = quote_ident(sa_table.name)
        remote_tableoid = self._tableoid_map[node.tableoid]

        table_columns_with_commas = ",".join(quote_ident(column.name) for column in sa_table.columns)
        table_columns_excluded_with_commas = ",".join(
            f"EXCLUDED.{quote_ident(column.name)}" for column in sa_table.columns)
        table_pk_with_commas = ",".join(quote_ident(column.name) for column in sa_table.primary_key.columns)
        target_schema_quoted = quote_ident(settings.TARGET_SCHEMA)
        remote_schema_quoted = quote_ident(settings.REMOTE_SCHEMA)
        insert_query = f"""
        INSERT INTO {target_schema_quoted}.{sa_table_quoted}
            SELECT {table_columns_with_commas} FROM {remote_schema_quoted}.{sa_table_quoted}
            WHERE ctid = $1 AND tableoid = $2
            ON CONFLICT ({table_pk_with_commas})
            DO UPDATE SET ({table_columns_with_commas})=({table_columns_excluded_with_commas})"""
        query_args = [node.ctid, remote_tableoid]

        async with await self.database_connector.connect() as connection:
            await self.database_connector.execute(connection, insert_query, *query_args)


class BatchOfDataWriterViaFDW(BaseDataWriterViaFDW):
    def write_data(self, *args, **kwargs):
        self._run_in_background(self._write_batch_of_data(*args, **kwargs))

    async def _write_batch_of_data(self, batch: DataBatch):
        sa_table = self._source_metadata.tables[batch.table]
        sa_table_quoted = quote_ident(sa_table.name)
        remote_keys = []
        ctid_list = []
        for key in batch.keys:
            remote_keys.append(self._tableoid_map[key[1]])
            ctid_list.append(key[0])

        table_columns_with_commas = ",".join(quote_ident(column.name) for column in sa_table.columns)
        table_columns_excluded_with_commas = ",".join(
            f"EXCLUDED.{quote_ident(column.name)}" for column in sa_table.columns)
        table_pk_with_commas = ",".join(quote_ident(column.name) for column in sa_table.primary_key.columns)
        target_schema_quoted = quote_ident(settings.TARGET_SCHEMA)
        remote_schema_quoted = quote_ident(settings.REMOTE_SCHEMA)
        insert_query = f"""
        WITH pairs (ctid, tableoid) AS (SELECT * FROM unnest($1::tid[], $2::oid[]))
        INSERT INTO {target_schema_quoted}.{sa_table_quoted}
            SELECT {table_columns_with_commas} FROM {remote_schema_quoted}.{sa_table_quoted} AS source
            JOIN pairs ON source.ctid = pairs.ctid AND source.tableoid = pairs.tableoid
            WHERE source.ctid = ANY($1::tid[])
            ON CONFLICT ({table_pk_with_commas})
            DO UPDATE SET ({table_columns_with_commas})=({table_columns_excluded_with_commas})
        """
        query_args = [ctid_list, remote_keys]

        async with await self.database_connector.connect() as connection:
            await self.database_connector.execute(connection, insert_query, *query_args)
