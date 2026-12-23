from typing import Protocol

import sqlalchemy as sa

from src.utils.database_config import DatabaseConfig


class DataWriterProtocol(Protocol):
    def __init__(
            self,
            source_db_config: DatabaseConfig,
            target_db_config: DatabaseConfig,
            source_metadata: sa.MetaData | None = None,
    ): ...

    def write_data(self, *args, **kwargs): ...

    async def __aenter__(self): ...

    async def __aexit__(self, exc_type, exc_val, exc_tb): ...
