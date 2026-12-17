"""Seeding a PostgreSQL database with FK-consistent test data of a given size.

Pipeline:
 1. restore the schema dump (no psql needed);
 2. save the definitions of keys, indexes and triggers from pg_catalog and drop them;
 3. pilot run on a small scale, build indexes, measure the size every table takes;
 4. compute the scale that gives the requested size, truncate, generate for real;
 5. re-create keys, indexes and triggers: this also validates the generated data;
 6. reset sequences, VACUUM ANALYZE, print a size report.
"""

from collections import defaultdict
from concurrent.futures import ThreadPoolExecutor, as_completed
from dataclasses import dataclass, field
from logging import getLogger
import os
from pathlib import Path
import re
import threading
import time

import psycopg2
from psycopg2 import errors

from src.seeder.catalog import Catalog, apply_key_definitions, load_catalog
from src.seeder.generator import (
    Statement,
    attempt_statements,
    reset_sequences_sql,
    table_statements,
    truncate_statement,
)
from src.seeder.overrides import OVERRIDES
from src.seeder.plan import ATTEMPTS_TABLE, Plan, is_scalable, make_plan
from src.seeder.postdata import PostData, capture_post_data, drop_post_data, post_data_batches
from src.seeder.sql_helpers import drop_helpers_sql, helper_functions_sql
from src.seeder.values import ExpressionBuilder


logger = getLogger("SEEDER")

DEFAULT_SIZE = "2GB"
DEFAULT_SEED = 42
DEFAULT_ATTEMPTS_SHARE = 0.25
PILOT_FRACTION = 0.02  # first pilot run size relative to the target; the second one is 3x bigger


def parse_size(text: str) -> int:
    m = re.fullmatch(r"\s*(\d+(?:\.\d+)?)\s*([kmgt]?i?b?)?\s*", text.lower())
    if not m:
        raise ValueError(f"cannot parse size {text!r}; use e.g. 2GB, 500MB")
    number = float(m.group(1))
    unit = (m.group(2) or "b").rstrip("b").rstrip("i")
    power = {"": 0, "k": 1, "m": 2, "g": 3, "t": 4}[unit]
    return int(number * 1024**power)


KIBI = 1024
PROGRESS_INTERVAL_SECONDS = 10


def human(size: float) -> str:
    for unit in ("B", "KB", "MB", "GB"):
        if abs(size) < KIBI or unit == "GB":
            return f"{size:.1f} {unit}" if unit != "B" else f"{int(size)} B"
        size /= KIBI
    return f"{size:.1f} GB"


def libpq_dsn(dsn: str) -> str:
    return re.sub(r"^postgresql\+\w+://", "postgresql://", dsn)


@dataclass
class SeedResult:
    database_size: int
    table_sizes: dict[str, int]
    rows: dict[str, int]
    attempts_rows: int
    planned_attempts: int
    elapsed: float
    scale: float
    sizes_by_group: dict[str, int] = field(default_factory=dict)


class Seeder:
    def __init__(
        self,
        dsn: str,
        schema_file: str | Path,
        *,
        size: str | int = DEFAULT_SIZE,
        seed: int = DEFAULT_SEED,
        jobs: int | None = None,
        attempts_share: float = DEFAULT_ATTEMPTS_SHARE,
        schema: str = "public",
        scale: float | None = None,
        attempts_rows: int | None = None,
    ):
        """`scale` and `attempts_rows` skip the size calibration: the same seed, scale and attempts give
        byte-for-byte the same data. Calibration depends on measured sizes, so it may pick a slightly
        different scale on another server."""
        self.dsn = libpq_dsn(dsn)
        self.schema_file = Path(schema_file)
        self.target = parse_size(size) if isinstance(size, str) else int(size)
        self.seed = seed
        self.jobs = jobs or min(8, os.cpu_count() or 2)
        self.attempts_share = attempts_share
        self.schema = schema
        self.fixed_scale = scale
        self.fixed_attempts = attempts_rows
        self._local = threading.local()
        self._connections: list = []

    # ---------- connections ----------

    def _connect(self, autocommit: bool = False):
        conn = psycopg2.connect(self.dsn)
        conn.autocommit = autocommit
        with conn.cursor() as cur:
            cur.execute("SET synchronous_commit = off; SET jit = off; SET statement_timeout = 0;")
            cur.execute("SET maintenance_work_mem = '256MB'; SET max_parallel_maintenance_workers = 0;")
        conn.commit() if not autocommit else None
        return conn

    def _worker_connection(self):
        conn = getattr(self._local, "conn", None)
        if conn is None or conn.closed:
            conn = self._connect()
            self._local.conn = conn
            self._connections.append(conn)
        return conn

    def _close_workers(self):
        for conn in self._connections:
            if not conn.closed:
                conn.close()
        self._connections.clear()
        self._local = threading.local()

    # ---------- public ----------

    def has_tables(self) -> bool:
        with psycopg2.connect(self.dsn) as conn, conn.cursor() as cur:
            cur.execute(
                "SELECT count(*) FROM pg_class WHERE relnamespace = %s::regnamespace AND relkind IN ('r', 'p')",
                (self.schema,),
            )
            return cur.fetchone()[0] > 0

    def run(self) -> SeedResult:
        started = time.monotonic()
        logger.info("target size %s, seed %s, %s parallel jobs", human(self.target), self.seed, self.jobs)
        self.restore_schema()

        conn = self._connect()
        post_data = capture_post_data(conn, self.schema)
        catalog = load_catalog(conn, self.schema)
        apply_key_definitions(catalog, post_data.keys)
        drop_post_data(conn, post_data, self.schema)
        with conn.cursor() as cur:
            cur.execute(helper_functions_sql())
        conn.commit()

        builder = ExpressionBuilder(catalog, rows={}, strides={}, seed=self.seed, overrides=OVERRIDES)

        # Two small pilot runs give a linear model "fixed overhead + bytes per unit of scale" for each part
        # of the database; a single point would overestimate the cost of a row because of per-table overhead
        # (219 attempt children with six indexes each).
        if self.fixed_scale is not None:
            scale, attempts_rows = self.fixed_scale, self.fixed_attempts or 0
        else:
            base = max(0.0005, min(0.02, PILOT_FRACTION * self.target / parse_size("2GB")))
            points = []
            for factor in (1, 3):
                pilot_scale = base * factor
                pilot_attempts = max(2000, round(1_000_000 * pilot_scale))
                logger.info(
                    "pilot run %s: scale %.4f, %s attempts", len(points) + 1, pilot_scale, f"{pilot_attempts:,}"
                )
                plan = make_plan(catalog, builder, pilot_scale, pilot_attempts)
                points.append(self._measure(conn, builder, catalog, plan, post_data=post_data, scale=pilot_scale))
            scale, attempts_rows = self._calibrate(points)
            scale = float(f"{scale:.4g}")

        logger.info("full run: scale %.4f, %s attempts", scale, f"{attempts_rows:,}")
        plan = make_plan(catalog, builder, scale, attempts_rows)
        self._generate(builder, catalog, plan)
        self._build_post_data(post_data)

        with conn.cursor() as cur:
            cur.execute(reset_sequences_sql(self.schema))
            cur.execute(drop_helpers_sql())
        conn.commit()
        conn.close()
        self._close_workers()
        self._vacuum_analyze()

        with psycopg2.connect(self.dsn) as conn:
            sizes = self._table_sizes(conn)
            database_size = self._database_size(conn)
            real_attempts = self._count_rows(conn, ATTEMPTS_TABLE)
        result = SeedResult(
            database_size=database_size,
            table_sizes=sizes,
            rows=plan.rows,
            attempts_rows=real_attempts,
            planned_attempts=attempts_rows,
            elapsed=time.monotonic() - started,
            scale=scale,
            sizes_by_group=self._group_sizes(catalog, sizes),
        )
        logger.info("done in %.0f s: database size %s", result.elapsed, human(database_size))
        return result

    # ---------- steps ----------

    def restore_schema(self) -> None:
        text = self.schema_file.read_text(encoding="utf-8")
        # psql meta-commands (\restrict, \unrestrict) are not SQL
        text = "\n".join(line for line in text.splitlines() if not line.startswith("\\"))
        conn = psycopg2.connect(self.dsn)
        try:
            # separate transactions: one transaction for thousands of objects runs out of lock slots
            with conn.cursor() as cur:
                cur.execute(f'DROP SCHEMA IF EXISTS "{self.schema}" CASCADE')
            conn.commit()
            with conn.cursor() as cur:
                cur.execute(f'CREATE SCHEMA "{self.schema}"')
                cur.execute(text)
            conn.commit()
        finally:
            conn.close()
        logger.info("schema restored from %s", self.schema_file)

    def _generate(self, builder: ExpressionBuilder, catalog: Catalog, plan: Plan) -> None:
        statements = attempt_statements(builder, catalog, plan) + table_statements(builder, catalog, plan)
        # big statements first so that the pool stays busy at the end
        statements.sort(key=lambda s: -s.rows)
        total = sum(s.rows for s in statements)
        logger.info("generating ~%s rows in %s statements", f"{total:,}", len(statements))
        self._run_parallel([[s] for s in statements], total)

    def _build_post_data(self, post_data: PostData) -> None:
        for batch in post_data_batches(post_data):
            by_table: dict[str, list] = defaultdict(list)
            for obj in batch:
                by_table[obj.table].append(obj)
            groups = [[Statement(o.name, o.ddl, 1) for o in objs] for objs in by_table.values()]
            if groups:
                logger.info("creating %s %s objects", len(batch), batch[0].kind)
                self._run_parallel(groups, sum(len(g) for g in groups))

    def _run_parallel(self, groups: list[list[Statement]], total: int) -> None:
        done = 0
        last_report = time.monotonic()

        def run_group(group: list[Statement]) -> int:
            conn = self._worker_connection()
            for statement in group:
                for attempt in range(5):
                    try:
                        with conn.cursor() as cur:
                            cur.execute(statement.sql)
                        conn.commit()
                        break
                    except (errors.DeadlockDetected, errors.LockNotAvailable):
                        conn.rollback()
                        time.sleep(0.5 * (attempt + 1))
                    except Exception as exc:
                        conn.rollback()
                        raise RuntimeError(f"{statement.label}: {exc}\n{statement.sql[:2000]}") from exc
                else:
                    raise RuntimeError(f"{statement.label}: gave up after repeated deadlocks")
            return sum(s.rows for s in group)

        with ThreadPoolExecutor(max_workers=self.jobs) as pool:
            futures = [pool.submit(run_group, g) for g in groups]
            for future in as_completed(futures):
                done += future.result()
                if time.monotonic() - last_report > PROGRESS_INTERVAL_SECONDS:
                    logger.info("  %d%%", 100 * done // max(total, 1))
                    last_report = time.monotonic()

    def _measure(self, conn, builder, catalog: Catalog, plan: Plan, *, post_data: PostData, scale: float) -> dict:
        """Generate a pilot plan, build indexes, vacuum (free space maps count in the final size too),
        measure, then empty the tables again."""
        self._generate(builder, catalog, plan)
        self._build_post_data(post_data)
        self._vacuum_analyze()
        sizes = self._table_sizes(conn)
        attempts_tables = {ATTEMPTS_TABLE, *catalog.tables[ATTEMPTS_TABLE].children}
        point = {
            "scale": scale,
            "attempts": self._count_rows(conn, ATTEMPTS_TABLE),
            "attempts_bytes": sum(sizes.get(t, 0) for t in attempts_tables),
            "scalable_bytes": sum(size for t, size in sizes.items() if t not in attempts_tables and is_scalable(t)),
            "database": self._database_size(conn),
        }
        point["other_bytes"] = point["database"] - point["attempts_bytes"] - point["scalable_bytes"]
        with conn.cursor() as cur:
            cur.execute(truncate_statement(catalog))
        conn.commit()
        drop_post_data(conn, post_data, self.schema)
        return point

    def _calibrate(self, points: list[dict]) -> tuple[float, int]:
        p1, p2 = points
        attempts_slope = (p2["attempts_bytes"] - p1["attempts_bytes"]) / max(p2["attempts"] - p1["attempts"], 1)
        attempts_fixed = p1["attempts_bytes"] - attempts_slope * p1["attempts"]
        scalable_slope = (p2["scalable_bytes"] - p1["scalable_bytes"]) / (p2["scale"] - p1["scale"])
        scalable_fixed = p1["scalable_bytes"] - scalable_slope * p1["scale"]
        other = max(p1["other_bytes"], p2["other_bytes"])
        logger.info(
            "model: other %s; attempts %s + %.0f B/row; scalable tables %s + %s per unit of scale",
            human(other),
            human(attempts_fixed),
            attempts_slope,
            human(scalable_fixed),
            human(scalable_slope),
        )

        attempts_budget = self.target * self.attempts_share
        rest_budget = self.target - other - attempts_budget - scalable_fixed
        if rest_budget <= 0 or attempts_budget <= attempts_fixed or scalable_slope <= 0:
            raise ValueError(
                f"target size {human(self.target)} is too small: the schema, reference tables and fixed "
                f"overhead alone take about {human(other + attempts_fixed + scalable_fixed)}"
            )
        attempts_rows = round((attempts_budget - attempts_fixed) / attempts_slope)
        return rest_budget / scalable_slope, attempts_rows

    def _count_rows(self, conn, table: str) -> int:
        with conn.cursor() as cur:
            cur.execute(f'SELECT count(*) FROM "{self.schema}"."{table}"')
            count = cur.fetchone()[0]
        conn.commit()
        return count

    def _table_sizes(self, conn) -> dict[str, int]:
        with conn.cursor() as cur:
            cur.execute(
                "SELECT relname, pg_total_relation_size(oid) FROM pg_class "
                "WHERE relnamespace = %s::regnamespace AND relkind = 'r'",
                (self.schema,),
            )
            sizes = dict(cur.fetchall())
        conn.commit()
        return sizes

    def _database_size(self, conn) -> int:
        with conn.cursor() as cur:
            cur.execute("SELECT pg_database_size(current_database())")
            size = cur.fetchone()[0]
        conn.commit()
        return size

    def _vacuum_analyze(self) -> None:
        conn = self._connect(autocommit=True)
        try:
            with conn.cursor() as cur:
                cur.execute("VACUUM ANALYZE")
        finally:
            conn.close()

    @staticmethod
    def _group_sizes(catalog: Catalog, sizes: dict[str, int]) -> dict[str, int]:
        groups: dict[str, int] = defaultdict(int)
        attempts_tables = {ATTEMPTS_TABLE, *catalog.tables[ATTEMPTS_TABLE].children}
        for table, size in sizes.items():
            if table in attempts_tables:
                groups[ATTEMPTS_TABLE + " (+ 219 children)"] += size
            else:
                groups[table] += size
        return dict(groups)
