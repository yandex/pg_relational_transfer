"""Building INSERT ... SELECT statements from the plan."""

from dataclasses import dataclass

from psycopg2 import sql

from src.seeder.catalog import Catalog, Table
from src.seeder.plan import ATTEMPTS_PARENT_FK_TABLE, ATTEMPTS_TABLE, Plan
from src.seeder.sql_helpers import HELPER_SCHEMA as H
from src.seeder.values import ExpressionBuilder


CHUNK_ROWS = 200_000
MAX_ATTEMPTS_PER_RESULT = 999  # attempt row number is result_row * 1000 + attempt index


@dataclass
class Statement:
    label: str
    sql: str
    rows: int  # expected rows, for progress reporting


def _ident(name: str) -> str:
    return '"' + name.replace('"', '""') + '"'


def insert_columns(builder: ExpressionBuilder, table: Table) -> list[str]:
    roles = builder.analysis(table.name).roles
    return [c for c in table.columns if roles[c].kind != "skip"]


def table_statements(
    builder: ExpressionBuilder, catalog: Catalog, plan: Plan, chunk: int = CHUNK_ROWS
) -> list[Statement]:
    statements = []
    for table in catalog.tables.values():
        count = plan.rows.get(table.name, 0)
        if count <= 0:
            continue
        columns = insert_columns(builder, table)
        exprs = [builder.value(table.name, c, "g.n") for c in columns]
        column_list = ", ".join(_ident(c) for c in columns)
        select_list = ",\n       ".join(exprs)
        if builder.deduplicates(table.name):
            # one statement, so that DISTINCT ON sees all rows
            keys = ", ".join(_ident(c) for c in builder.dedup_columns(table.name))
            aliased = ",\n       ".join(f"{e} AS {_ident(c)}" for e, c in zip(exprs, columns, strict=True))
            statements.append(
                Statement(
                    label=table.name,
                    sql=(
                        f"INSERT INTO {_ident(catalog.schema)}.{_ident(table.name)} ({column_list})\n"
                        f"SELECT DISTINCT ON ({keys}) {column_list} FROM (\n"
                        f"SELECT {aliased}\nFROM generate_series(1::bigint, {count}::bigint) AS g(n)\n"
                        f") AS generated ORDER BY {keys}"
                    ),
                    rows=count,
                )
            )
            continue
        for low in range(1, count + 1, chunk):
            high = min(count, low + chunk - 1)
            statements.append(
                Statement(
                    label=table.name,
                    sql=(
                        f"INSERT INTO {_ident(catalog.schema)}.{_ident(table.name)} ({column_list})\n"
                        f"SELECT {select_list}\nFROM generate_series({low}::bigint, {high}::bigint) AS g(n)"
                    ),
                    rows=high - low + 1,
                )
            )
    return statements


def attempt_statements(builder: ExpressionBuilder, catalog: Catalog, plan: Plan) -> list[Statement]:
    """Attempts go straight into the inheritance child whose CHECK range holds their result_id,
    the way the application writes them. Every result gets a random number of attempts."""
    parent = catalog.tables.get(ATTEMPTS_TABLE)
    if parent is None or plan.attempts_rows <= 0:
        return []
    results_rows = plan.rows.get(ATTEMPTS_PARENT_FK_TABLE, 0)
    if results_rows == 0:
        return []
    stride = plan.strides.get(ATTEMPTS_PARENT_FK_TABLE, 1)
    average = plan.attempts_rows / results_rows
    fk = parent.fk_for_column("result_id")
    results_table = catalog.tables[fk.ref_table]
    salt = builder.salt(ATTEMPTS_TABLE, "attempts_per_result")
    # exponential distribution: most results have one or two attempts, a few have dozens
    k = f"least({MAX_ATTEMPTS_PER_RESULT}, floor(-{average} * ln(1 - {H}.r(g.m, {salt})) + 0.5)::int)"

    columns = insert_columns(builder, parent)
    n = "(g.m * 1000 + j.j)"
    exprs = []
    for column in columns:
        if column == "result_id":
            exprs.append(builder.value(results_table.name, fk.ref_columns[0], "g.m"))
        else:
            exprs.append(builder.value(ATTEMPTS_TABLE, column, n))
    column_list = ", ".join(_ident(c) for c in columns)
    select_list = ",\n       ".join(exprs)

    statements = []
    children = parent.children or [parent.name]
    for child_name in children:
        child = catalog.tables[child_name]
        if child.range_check is None:
            continue
        _, low, high = child.range_check
        m_low = max(1, (low + stride - 1) // stride)
        m_high = min(results_rows, (high - 1) // stride)
        if m_low > m_high:
            continue
        statements.append(
            Statement(
                label=child_name,
                sql=(
                    f"INSERT INTO {_ident(catalog.schema)}.{_ident(child_name)} ({column_list})\n"
                    f"SELECT {select_list}\n"
                    f"FROM generate_series({m_low}::bigint, {m_high}::bigint) AS g(m)\n"
                    f"CROSS JOIN LATERAL generate_series(1, {k}) AS j(j)"
                ),
                rows=round((m_high - m_low + 1) * average),
            )
        )
    return statements


def truncate_statement(catalog: Catalog) -> str:
    names = ", ".join(f"{_ident(catalog.schema)}.{_ident(t)}" for t in catalog.tables)
    return f"TRUNCATE {names}"


def reset_sequences_sql(schema: str) -> sql.Composed:
    return sql.SQL(
        """
        DO $$
        DECLARE r record;
        BEGIN
          FOR r IN
            SELECT c.relname AS tbl, a.attname AS col,
                   pg_get_serial_sequence(format('%I.%I', n.nspname, c.relname), a.attname) AS seq
            FROM pg_attribute a
            JOIN pg_class c ON c.oid = a.attrelid
            JOIN pg_namespace n ON n.oid = c.relnamespace
            WHERE n.nspname = {schema} AND c.relkind = 'r' AND a.attnum > 0 AND NOT a.attisdropped
          LOOP
            IF r.seq IS NOT NULL THEN
              EXECUTE format('SELECT setval(%L, coalesce((SELECT max(%I) FROM %I.%I), 0) + 1, false)',
                             r.seq, r.col, {schema}, r.tbl);
            END IF;
          END LOOP;
        END $$;
        """
    ).format(schema=sql.Literal(schema))
