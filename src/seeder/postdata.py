"""Post-data objects: primary keys, unique and exclusion constraints, indexes, foreign keys and triggers.

Bulk loading into bare tables and building indexes afterwards is several times faster than loading into
indexed tables. Re-creating the constraints after the load also validates the generated data: a broken
foreign key or a duplicate fails the run instead of going unnoticed.
"""

from dataclasses import dataclass
from logging import getLogger

from psycopg2 import sql
from psycopg2.extensions import connection as pg_connection


logger = getLogger("SEEDER")


@dataclass
class PostDataObject:
    kind: str  # "constraint", "index", "fk", "trigger"
    table: str
    name: str
    ddl: str


@dataclass
class PostData:
    objects: list[PostDataObject]
    keys: list[dict]  # structured key info for the generator (see catalog.apply_key_definitions)


def capture_post_data(conn: pg_connection, schema: str = "public") -> PostData:
    objects: list[PostDataObject] = []
    keys: list[dict] = []
    with conn.cursor() as cur:
        cur.execute(
            """
            SELECT con.contype, cl.relname, con.conname, pg_get_constraintdef(con.oid),
                   ARRAY(SELECT a.attname FROM unnest(con.conkey) WITH ORDINALITY k(attnum, ord)
                         JOIN pg_attribute a ON a.attrelid = con.conrelid AND a.attnum = k.attnum
                         ORDER BY k.ord)::text[],
                   rc.relname,
                   ARRAY(SELECT a.attname FROM unnest(con.confkey) WITH ORDINALITY k(attnum, ord)
                         JOIN pg_attribute a ON a.attrelid = con.confrelid AND a.attnum = k.attnum
                         ORDER BY k.ord)::text[],
                   ARRAY(SELECT op.oprname FROM unnest(con.conexclop) o(oid)
                         JOIN pg_operator op ON op.oid = o.oid)::text[]
            FROM pg_constraint con
            JOIN pg_class cl ON cl.oid = con.conrelid
            LEFT JOIN pg_class rc ON rc.oid = con.confrelid
            WHERE con.connamespace = %s::regnamespace AND con.contype IN ('p', 'u', 'x', 'f')
            ORDER BY cl.relname, con.conname
            """,
            (schema,),
        )
        for contype, table, name, definition, columns, ref_table, ref_columns, excl_ops in cur.fetchall():
            ddl = (
                sql.SQL("ALTER TABLE ONLY {}.{} ADD CONSTRAINT {} ")
                .format(sql.Identifier(schema), sql.Identifier(table), sql.Identifier(name))
                .as_string(conn)
                + definition
            )
            objects.append(PostDataObject("fk" if contype == "f" else "constraint", table, name, ddl))
            key = {"kind": contype, "table": table, "name": name, "columns": list(columns)}
            if contype == "f":
                key["ref_table"] = ref_table
                key["ref_columns"] = list(ref_columns)
            if contype == "x":
                # only the "=" parts of an exclusion constraint behave like a unique key
                key["columns"] = [c for c, op in zip(columns, excl_ops, strict=False) if op == "="]
            keys.append(key)

        cur.execute(
            """
            SELECT cl.relname, ic.relname, pg_get_indexdef(i.indexrelid), i.indisunique,
                   ARRAY(SELECT a.attname FROM unnest(i.indkey) k(attnum)
                         JOIN pg_attribute a ON a.attrelid = i.indrelid AND a.attnum = k.attnum)::text[],
                   i.indexprs IS NOT NULL, pg_get_expr(i.indpred, i.indrelid)
            FROM pg_index i
            JOIN pg_class ic ON ic.oid = i.indexrelid
            JOIN pg_class cl ON cl.oid = i.indrelid
            WHERE cl.relnamespace = %s::regnamespace
              AND NOT EXISTS (SELECT 1 FROM pg_constraint c WHERE c.conindid = i.indexrelid)
            ORDER BY cl.relname, ic.relname
            """,
            (schema,),
        )
        for table, name, ddl, is_unique, columns, has_expressions, predicate in cur.fetchall():
            objects.append(PostDataObject("index", table, name, ddl))
            if is_unique and not has_expressions:
                keys.append(
                    {"kind": "i", "table": table, "name": name, "columns": list(columns), "predicate": predicate}
                )

        cur.execute(
            """
            SELECT cl.relname, t.tgname, pg_get_triggerdef(t.oid)
            FROM pg_trigger t JOIN pg_class cl ON cl.oid = t.tgrelid
            WHERE cl.relnamespace = %s::regnamespace AND NOT t.tgisinternal
            """,
            (schema,),
        )
        for table, name, ddl in cur.fetchall():
            objects.append(PostDataObject("trigger", table, name, ddl))
    return PostData(objects=objects, keys=keys)


def drop_post_data(conn: pg_connection, post_data: PostData, schema: str = "public") -> None:
    dropped = 0
    with conn.cursor() as cur:
        for kind in ("trigger", "fk", "index", "constraint"):
            for obj in post_data.objects:
                if obj.kind != kind:
                    continue
                if kind == "trigger":
                    stmt = sql.SQL("DROP TRIGGER {} ON {}.{}").format(
                        sql.Identifier(obj.name), sql.Identifier(schema), sql.Identifier(obj.table)
                    )
                elif kind == "index":
                    stmt = sql.SQL("DROP INDEX {}.{}").format(sql.Identifier(schema), sql.Identifier(obj.name))
                else:
                    stmt = sql.SQL("ALTER TABLE ONLY {}.{} DROP CONSTRAINT {}").format(
                        sql.Identifier(schema), sql.Identifier(obj.table), sql.Identifier(obj.name)
                    )
                cur.execute(stmt)
                dropped += 1
                if dropped % 200 == 0:  # keep the number of locks held by one transaction small
                    conn.commit()
    conn.commit()


def post_data_batches(post_data: PostData) -> list[list[PostDataObject]]:
    """Groups that must run in order; objects inside a group are independent and can run in parallel.
    Primary and unique keys go first because foreign keys need them."""
    order = ("constraint", "index", "fk", "trigger")
    return [[o for o in post_data.objects if o.kind == kind] for kind in order]
