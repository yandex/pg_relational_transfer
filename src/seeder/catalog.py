"""Reading the structure of a PostgreSQL schema from pg_catalog.

The seeder needs more than SQLAlchemy reflection gives: inheritance children with their CHECK ranges,
partial unique indexes, EXCLUDE constraints, enum labels and exact column types.
"""

from dataclasses import dataclass, field
import re

from psycopg2.extensions import connection as pg_connection


@dataclass
class Column:
    name: str
    type_name: str  # format_type() output, e.g. "character varying(255)", "integer[]"
    base_type: str  # pg_type.typname of the element type, e.g. "varchar", "int4"
    is_array: bool
    not_null: bool
    has_default: bool
    max_length: int | None  # for varchar(n)
    numeric_precision: tuple[int, int] | None  # (precision, scale) for numeric(p, s)
    enum_labels: list[str] | None
    is_identity: bool
    is_generated: bool


@dataclass
class ForeignKey:
    name: str
    columns: list[str]
    ref_table: str
    ref_columns: list[str]


@dataclass
class Table:
    name: str
    oid: int
    columns: dict[str, Column]
    primary_key: list[str] = field(default_factory=list)
    foreign_keys: list[ForeignKey] = field(default_factory=list)
    # Column sets that must be unique together: UNIQUE constraints, unique indexes (partial too)
    # and the "=" columns of EXCLUDE constraints.
    unique_sets: list[list[str]] = field(default_factory=list)
    # Partial unique indexes: (columns, predicate). Kept apart because the generator can often
    # make the predicate false instead of making the columns unique.
    partial_unique_sets: list[tuple[list[str], str]] = field(default_factory=list)
    inherits_from: str | None = None
    # For inheritance children: the (column, low, high) range from their CHECK constraint.
    range_check: tuple[str, int, int] | None = None
    children: list[str] = field(default_factory=list)

    def fk_for_column(self, column: str) -> ForeignKey | None:
        for fk in self.foreign_keys:
            if column in fk.columns:
                return fk
        return None


@dataclass
class Catalog:
    schema: str
    tables: dict[str, Table]

    def referencing(self, table: str) -> list[tuple[str, ForeignKey]]:
        return [(t.name, fk) for t in self.tables.values() for fk in t.foreign_keys if fk.ref_table == table]


_RANGE_CHECK_RE = re.compile(r"\(\((\w+) >= (\d+)\) AND \(\1 < (\d+)\)\)")


def load_catalog(conn: pg_connection, schema: str = "public") -> Catalog:
    """Read tables, columns, keys and constraints. Works both with and without post-data objects:
    keys and indexes are read from `saved` definitions when they have already been dropped."""
    tables: dict[str, Table] = {}
    with conn.cursor() as cur:
        cur.execute(
            """
            SELECT c.oid, c.relname
            FROM pg_class c
            WHERE c.relnamespace = %s::regnamespace AND c.relkind IN ('r', 'p')
            ORDER BY c.relname
            """,
            (schema,),
        )
        oid_to_name = {}
        for oid, name in cur.fetchall():
            tables[name] = Table(name=name, oid=oid, columns={})
            oid_to_name[oid] = name

        cur.execute(
            """
            SELECT c.relname, a.attname, format_type(a.atttypid, a.atttypmod),
                   CASE WHEN t.typcategory = 'A' THEN et.typname ELSE t.typname END,
                   t.typcategory = 'A',
                   a.attnotnull, a.atthasdef,
                   a.atttypmod,
                   CASE WHEN t.typcategory = 'A' THEN et.oid ELSE t.oid END,
                   a.attidentity <> '', a.attgenerated <> ''
            FROM pg_attribute a
            JOIN pg_class c ON c.oid = a.attrelid
            JOIN pg_type t ON t.oid = a.atttypid
            LEFT JOIN pg_type et ON et.oid = t.typelem
            WHERE c.relnamespace = %s::regnamespace AND c.relkind IN ('r', 'p')
              AND a.attnum > 0 AND NOT a.attisdropped
            ORDER BY c.relname, a.attnum
            """,
            (schema,),
        )
        enum_type_oids = set()
        raw_columns = cur.fetchall()
        for row in raw_columns:
            enum_type_oids.add(row[8])
        cur.execute(
            "SELECT enumtypid, array_agg(enumlabel ORDER BY enumsortorder) FROM pg_enum "
            "WHERE enumtypid = ANY(%s) GROUP BY enumtypid",
            (list(enum_type_oids),),
        )
        enum_labels = dict(cur.fetchall())

        for rel, att, type_name, base, is_array, not_null, has_def, typmod, type_oid, ident, gen in raw_columns:
            max_length = typmod - 4 if base in ("varchar", "bpchar") and typmod > 0 else None
            precision = None
            if base == "numeric" and typmod > 0:
                precision = (((typmod - 4) >> 16) & 0xFFFF, (typmod - 4) & 0xFFFF)
            tables[rel].columns[att] = Column(
                name=att,
                type_name=type_name,
                base_type=base,
                is_array=is_array,
                not_null=not_null,
                has_default=has_def,
                max_length=max_length,
                numeric_precision=precision,
                enum_labels=enum_labels.get(type_oid),
                is_identity=ident,
                is_generated=gen,
            )

        # inheritance
        cur.execute(
            """
            SELECT i.inhrelid, i.inhparent FROM pg_inherits i
            JOIN pg_class c ON c.oid = i.inhrelid
            WHERE c.relnamespace = %s::regnamespace
            """,
            (schema,),
        )
        for child, parent in cur.fetchall():
            if child in oid_to_name and parent in oid_to_name:
                tables[oid_to_name[child]].inherits_from = oid_to_name[parent]
                tables[oid_to_name[parent]].children.append(oid_to_name[child])
        for t in tables.values():
            t.children.sort()

        cur.execute(
            """
            SELECT conrelid, pg_get_constraintdef(oid) FROM pg_constraint
            WHERE contype = 'c' AND connamespace = %s::regnamespace
            """,
            (schema,),
        )
        for relid, definition in cur.fetchall():
            name = oid_to_name.get(relid)
            if name is None or tables[name].inherits_from is None:
                continue
            m = _RANGE_CHECK_RE.search(definition)
            if m:
                tables[name].range_check = (m.group(1), int(m.group(2)), int(m.group(3)))
    return Catalog(schema=schema, tables=tables)


def apply_key_definitions(catalog: Catalog, keys: list[dict]) -> None:
    """Fill primary keys, foreign keys and unique sets from saved post-data definitions
    (see postdata.capture_post_data)."""
    for key in keys:
        table = catalog.tables.get(key["table"])
        if table is None:
            continue
        kind = key["kind"]
        if kind == "p":
            table.primary_key = key["columns"]
        elif kind == "f":
            table.foreign_keys.append(
                ForeignKey(
                    name=key["name"],
                    columns=key["columns"],
                    ref_table=key["ref_table"],
                    ref_columns=key["ref_columns"],
                )
            )
        elif kind == "i" and key.get("predicate"):
            table.partial_unique_sets.append((key["columns"], key["predicate"]))
        elif kind in ("u", "x", "i") and key["columns"] and key["columns"] not in table.unique_sets:
            table.unique_sets.append(key["columns"])
