import asyncio
from logging import getLogger
import os
import sys

import click

from src.common.enums import RuleLoaderTypes, WalkerVersion, WriterVersion
from src.config import settings
from src.task_managers import DataManager, SchemaManager
from src.utils.database_config import DatabaseConfig, build_dsn, create_database_config_from_dsn
from src.utils.path_builder import PathBuilder


logger = getLogger("CLI")


def read_database_config(dsn: str, password_from_env_vars: str | None = None) -> DatabaseConfig:
    if not dsn:
        raise ValueError("Database connection url is required")
    db_config = create_database_config_from_dsn(dsn)

    if db_config.password is None:
        db_config.password = (
            password_from_env_vars
            if password_from_env_vars is not None
            else click.prompt(f"password for {db_config.dsn}", hide_input=True)
        )
    return db_config


@click.command("print-schema")
@click.option("--db", required=True, help="Database connection url")
@click.option(
    "--table",
    required=False,
    default=[],
    help="Origin table name(s). If empty, outputs the entire schema.",
    multiple=True,
)
@click.option("--output", required=False, help="Name of the output file. By default the output is in stdout")
def print_schema(db: str, table: list[str], output: str | None = None) -> None:
    """Output a schema of dependent tables in the PlantUML language to standard output."""
    # TODO: добавить возможность прокинуть схему (по умолчанию public)
    file = open(output, "w") if output else sys.stdout  # TODO: move it to class
    try:
        db_config = read_database_config(db, password_from_env_vars=settings.DB_PASSWORD)
        SchemaManager.print_schema(db_config=db_config, source_tables=table, output=file)
    except Exception:
        logger.exception("An exception occurred during operation")
    finally:
        if output:
            file.close()


@click.command("clone-schema")
@click.option("--source-db", required=True, help="Source database connection url")
@click.option("--target-db", required=True, help="Target database connection url")
def clone_schema(source_db: str, target_db: str) -> None:
    """Clone a schema from one database to another."""
    # TODO: добавить возможность прокинуть параметр --schema + через ENV
    try:
        source_db_config = read_database_config(source_db, password_from_env_vars=settings.SOURCE_DB_PASSWORD)
        target_db_config = read_database_config(target_db, password_from_env_vars=settings.TARGET_DB_PASSWORD)
        SchemaManager.clone_schema(
            source_db_config=source_db_config, target_db_config=target_db_config, schema_name="public"
        )
    except Exception:
        logger.exception("An exception occurred during operation")


@click.command("clear-schema")
@click.option("--db", required=True, help="Database connection url")
@click.option("--schema", required=False, help="Schema for clearing (default=public)", default="public")
def clear_schema(db: str, schema: str) -> None:
    """Clear database schema."""
    try:
        db_config = read_database_config(db, password_from_env_vars=settings.DB_PASSWORD)
        SchemaManager.recreate_schema(db_config=db_config, schema=schema)
    except Exception:
        logger.exception("An exception occurred during operation")


@click.command("clone-data")
@click.option("--source-db", required=True, help="Source database connection url")
@click.option("--target-db", required=True, help="Target database connection url")
@click.option(
    "--rule-path",
    required=True,
    help="Path to the file with the walker rules",
)
@click.option("--walker", required=False, help="Walker version", default=WalkerVersion.DATA_GRAPH_WALKER)
@click.option("--writer", required=False, help="Writer version", default=WriterVersion.VIA_FDW_SINGLE)
def clone_data(source_db: str, target_db: str, rule_path: str, walker: WalkerVersion, writer: WriterVersion) -> None:
    """Transfer related data from one database to another."""
    try:
        source_db_config = read_database_config(source_db, password_from_env_vars=settings.SOURCE_DB_PASSWORD)
        target_db_config = read_database_config(target_db, password_from_env_vars=settings.TARGET_DB_PASSWORD)
        data_manager = DataManager(
            source_db_config=source_db_config,
            target_db_config=target_db_config,
            walker_version=walker,
            writer_version=writer,
            rule_path=rule_path,
        )
        asyncio.run(data_manager.clone_data())
    except Exception:
        logger.exception("An exception occurred during operation")


@click.command("clear-data")
@click.option("--db", required=True, help="Database connection string")
def clear_data(db: str) -> None:
    """Clear database data"""
    # TODO: добавить возможность прокинуть параметр --schema + через ENV
    try:
        db_config = read_database_config(db, password_from_env_vars=settings.DB_PASSWORD)
        DataManager.delete_data(db_config=db_config)
    except Exception:
        logger.exception("An exception occurred during operation")


@click.command("build-path")
@click.option("--db", required=True, help="Database connection string")
@click.option(
    "--rule-path",
    required=True,
    help="Path to the file with the graph rules. ",
)
@click.option("--max-depth", required=False, help="Max depth of the path", default=10)
@click.option("--output-path", required=False, help="Path to the output file", default="path.yaml")
@click.option("--rule-loader-type", required=False, help="Type of rule loader", default=RuleLoaderTypes.INCLUDING)
def build_path(db: str, rule_path: str, max_depth: int, output_path: str, rule_loader_type: RuleLoaderTypes) -> None:
    """Write path through the table graph for given db with given rules."""
    PathBuilder.build_path(
        db_connection_string=db,
        rule_path=rule_path,
        max_depth=max_depth,
        output_path=output_path,
        rule_loader_type=rule_loader_type,
    )


def default_seed_dsn() -> str:
    """Connection to the database from docker-compose.yml, taken from .env (POSTGRES_* or DB_SOURCE_*)."""
    user = os.environ.get("POSTGRES_USER") or os.environ.get("DB_SOURCE_USERNAME") or "postgres"
    password = os.environ.get("POSTGRES_PASSWORD") or os.environ.get("DB_SOURCE_PASSWORD")
    database = os.environ.get("POSTGRES_DB") or os.environ.get("DB_SOURCE_NAME") or user
    port = os.environ.get("POSTGRES_PORT") or os.environ.get("DB_SOURCE_PORT") or "5432"
    host = os.environ.get("POSTGRES_HOST", "localhost")
    return build_dsn(
        dialect="postgresql", driver=None, username=user, password=password, host=host, port=port, database=database
    )


@click.command("seed")
@click.option("--db", required=False, help="Database connection url. By default the database from .env")
@click.option(
    "--schema-file",
    default="kelvin-schema.sql",
    show_default=True,
    type=click.Path(exists=True, dir_okay=False),
    help="Schema-only dump to restore before seeding",
)
@click.option("--size", default="2GB", show_default=True, help="Target database size, e.g. 2GB, 500MB")
@click.option("--seed", "seed_value", default=42, show_default=True, help="Random seed: same seed, same data")
@click.option("--jobs", default=None, type=int, help="Parallel connections. By default the number of CPUs (max 8)")
@click.option(
    "--attempts-share",
    default=0.25,
    show_default=True,
    help="Share of the size taken by results_clessonattempt",
)
@click.option("--scale", default=None, type=float, help="Fixed scale instead of calibrating to --size (reproducible)")
@click.option("--attempts", default=None, type=int, help="Fixed number of attempts, used together with --scale")
@click.option("--yes", is_flag=True, help="Do not ask before re-creating a non-empty schema")
def seed(  # noqa: PLR0917 (click passes options positionally)
    db: str | None,
    schema_file: str,
    size: str,
    seed_value: int,
    jobs: int | None,
    attempts_share: float,
    scale: float | None,
    attempts: int | None,
    yes: bool,
) -> None:
    """Re-create the schema from a dump and fill it with FK-consistent test data of a given size."""
    from src.seeder.seeder import Seeder, human  # noqa: PLC0415 (keeps the other commands fast to start)

    db_config = read_database_config(db or default_seed_dsn(), password_from_env_vars=settings.DB_PASSWORD)
    seeder = Seeder(
        dsn=db_config.dsn,
        schema_file=schema_file,
        size=size,
        seed=seed_value,
        jobs=jobs,
        attempts_share=attempts_share,
        scale=scale,
        attempts_rows=attempts,
    )
    if seeder.has_tables() and not yes:
        click.confirm(
            f"Schema public in {db_config.database} already has tables. Drop it and fill it again?", abort=True
        )
    result = seeder.run()

    click.echo(f"\nDatabase size: {human(result.database_size)} (target {size}), {result.elapsed / 60:.1f} min")
    click.echo(f"Attempts: {result.attempts_rows:,} rows, users: {result.rows.get('accounts_user', 0):,}")
    click.echo(f"Same data again: --seed {seed_value} --scale {result.scale:g} --attempts {result.planned_attempts}")
    click.echo("Largest tables (with indexes):")
    for table, table_size in sorted(result.sizes_by_group.items(), key=lambda x: -x[1])[:15]:
        click.echo(f"  {human(table_size):>10}  {table}")
