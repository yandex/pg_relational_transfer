"""SQL expressions for column values.

Every value of row number `n` of table `T` is a pure SQL expression of `n`. A foreign key to parent `P` picks a
parent row number `m` and evaluates the parent's own expression for the referenced column at `m`. So children
never query their parents, tables can be loaded in any order and in parallel, and composite or non-PK
references (FK to a slug) work the same way as FK to an id.
"""

from dataclasses import dataclass, field
from math import gcd, prod
import re
import zlib

from src.seeder.catalog import Catalog, Column, ForeignKey, Table
from src.seeder.sql_helpers import HELPER_SCHEMA as H


# Large primes used to turn a row number into a pseudo-random permutation of parent rows.
_PERMUTATION_MULTIPLIERS = (1_000_003, 998_244_353, 1_000_000_007, 2_147_483_647, 4_294_967_311)

TEXT_TYPES = {"varchar", "text", "bpchar", "citext", "name"}
INT_TYPES = {"int2", "int4", "int8"}
# Types that can hold a different value for every row (used to satisfy UNIQUE constraints),
# in order of preference.
UNIQUABLE_PREFERENCE = ("text", "uuid", "timestamp", "int")


class SeederSchemaError(Exception):
    pass


@dataclass
class Role:
    kind: str  # "pk", "fk_pick", "fk_identity", "fk_radix", "unique", "override", "generic", "skip"
    fk: ForeignKey | None = None
    template: str | None = None


@dataclass
class TableAnalysis:
    roles: dict[str, Role]
    # foreign keys whose parent rows are taken from a mixed-radix decomposition of the row number:
    # this makes every combination of their values unique
    radix_fks: list[ForeignKey] = field(default_factory=list)
    identity_fks: list[ForeignKey] = field(default_factory=list)


@dataclass
class FkSettings:
    skew: float = 2.0
    null_fraction: float = 0.3


@dataclass
class TableOverride:
    columns: dict[str, str] = field(default_factory=dict)  # column -> template, see render_template()
    skip_unique: bool = False  # the override takes care of all unique sets itself
    fk: dict[str, FkSettings] = field(default_factory=dict)  # by first FK column


def stable_salt(seed: int, *parts: str) -> int:
    value = zlib.crc32(".".join(parts).encode()) & 0x7FFFFFFF
    return (value * 1_000_003 + seed) % 2_000_000_000_000


def type_class(column: Column) -> str:
    if column.is_array:
        return "array"
    if column.enum_labels:
        return "enum"
    b = column.base_type
    if b in TEXT_TYPES:
        return "text"
    if b in INT_TYPES:
        return "int"
    if b in ("timestamptz", "timestamp"):
        return "timestamp"
    return b  # uuid, bool, jsonb, date, float8, numeric, tstzrange, bytea, ...


def _uniquable(column: Column) -> str | None:
    cls = type_class(column)
    if cls == "int" and column.base_type == "int2":
        return None
    if cls in UNIQUABLE_PREFERENCE:
        return cls
    return None


def permutation_multiplier(size: int) -> int:
    for a in _PERMUTATION_MULTIPLIERS:
        if gcd(a, size) == 1:
            return a
    return 1


_EQ_LITERAL_RE = re.compile(r"\(?(\w+)\)?(?:::[\w ]+)? = '([^']*)'")
_TEMPLATE_RE = re.compile(r"\{(n|salt|rows:\w+|col:\w+|ref:\w+\.\w+:(?:[^{}]|\{[^{}]*\})+)\}")


class ExpressionBuilder:
    def __init__(
        self,
        catalog: Catalog,
        rows: dict[str, int],
        strides: dict[str, int],
        seed: int,
        overrides: dict[str, TableOverride],
    ):
        self.catalog = catalog
        self.rows = rows
        self.strides = strides
        self.seed = seed
        self.overrides = overrides
        self._analysis: dict[str, TableAnalysis] = {}

    # ---------- structure analysis (does not depend on row counts) ----------

    def analysis(self, table_name: str) -> TableAnalysis:
        if table_name not in self._analysis:
            self._analysis[table_name] = self._analyze(self.catalog.tables[table_name])
        return self._analysis[table_name]

    def _analyze(self, table: Table) -> TableAnalysis:  # noqa: PLR0912
        override = self.overrides.get(table.name, TableOverride())
        roles: dict[str, Role] = {}
        for column in table.columns.values():
            if column.is_generated:
                roles[column.name] = Role("skip")
        for column_name, template in override.columns.items():
            if column_name not in table.columns:
                raise SeederSchemaError(f"override for unknown column {table.name}.{column_name}")
            roles[column_name] = Role("override", template=template)

        analysis = TableAnalysis(roles=roles)
        pk = table.primary_key
        unique_sets = [list(u) for u in table.unique_sets]
        if len(pk) == 1:
            unique_sets.append(list(pk))

        # A foreign key that is unique by itself (one-to-one) maps child row n to a distinct parent row.
        for fk in table.foreign_keys:
            if any(c in roles for c in fk.columns):
                continue
            if any(set(u) == set(fk.columns) for u in unique_sets):
                analysis.identity_fks.append(fk)
                for c in fk.columns:
                    roles[c] = Role("fk_identity", fk=fk)

        if len(pk) == 1 and pk[0] not in roles:
            roles[pk[0]] = Role("pk")

        if not override.skip_unique:
            for unique in table.unique_sets:
                self._resolve_unique_set(table, unique, roles, analysis)
            for columns, predicate in table.partial_unique_sets:
                if self._predicate_is_false_for_generated_rows(predicate, roles, table):
                    continue
                self._resolve_unique_set(table, columns, roles, analysis)

        for fk in table.foreign_keys:
            if all(c not in roles for c in fk.columns):
                for c in fk.columns:
                    roles[c] = Role("fk_pick", fk=fk)
            elif any(c not in roles for c in fk.columns):
                raise SeederSchemaError(
                    f"{table.name}: foreign key {fk.name} is only partly covered by an override; "
                    "override all of its columns"
                )

        for column in table.columns.values():
            roles.setdefault(column.name, Role("generic"))
        return analysis

    def _resolve_unique_set(self, table: Table, unique: list[str], roles: dict[str, Role], an: TableAnalysis):
        if any(roles.get(c) and roles[c].kind in ("pk", "fk_identity", "unique", "override") for c in unique):
            return  # one column already differs in every row (or an override owns the set)
        if an.radix_fks and all(c in unique for fk in an.radix_fks for c in fk.columns):
            return
        candidates = [
            (UNIQUABLE_PREFERENCE.index(cls), i, c)
            for i, c in enumerate(unique)
            if c not in roles and table.fk_for_column(c) is None and (cls := _uniquable(table.columns[c])) is not None
        ]
        if candidates:
            roles[min(candidates)[2]] = Role("unique")
            return
        fks = []
        for c in unique:
            fk = table.fk_for_column(c)
            if fk is not None and fk not in fks and all(col in unique for col in fk.columns):
                fks.append(fk)
        if not fks:
            raise SeederSchemaError(f"{table.name}: cannot make {unique} unique automatically; add an override")
        if an.radix_fks:
            raise SeederSchemaError(
                f"{table.name}: two different unique sets need foreign-key combinations ({unique}); add an override"
            )
        an.radix_fks = fks
        for fk in fks:
            for c in fk.columns:
                roles[c] = Role("fk_radix", fk=fk)

    def _predicate_is_false_for_generated_rows(self, predicate: str, roles: dict[str, Role], table: Table) -> bool:
        """`category = 'draft_basket'`-style predicates never match generated text, so such
        partial unique indexes need no special care."""
        for column, _literal in _EQ_LITERAL_RE.findall(predicate):
            if column in table.columns and type_class(table.columns[column]) == "text":
                role = roles.get(column)
                if role is None or role.kind in ("generic", "unique"):
                    return True
        return False

    def deduplicates(self, table_name: str) -> bool:
        """Tables with unique foreign-key pairs (student, course) that nothing references pick both parents
        with skew and drop repeated pairs in the INSERT: some courses get many students, some few. Tables that
        are referenced keep exact enumeration of pairs, because a dropped row would break references to it."""
        if not self.analysis(table_name).radix_fks:
            return False
        return all(child == table_name for child, _ in self.catalog.referencing(table_name))

    def dedup_columns(self, table_name: str) -> list[str]:
        return [c for fk in self.analysis(table_name).radix_fks for c in fk.columns]

    # ---------- expressions ----------

    def salt(self, *parts: str) -> int:
        return stable_salt(self.seed, *parts)

    def value(self, table_name: str, column_name: str, n: str) -> str:
        """SQL expression of the value of `column_name` in row number `n` (an SQL expression)."""
        table = self.catalog.tables[table_name]
        column = table.columns[column_name]
        role = self.analysis(table_name).roles[column_name]
        cast = f"::{column.type_name}"
        if role.kind == "override":
            return "(" + self.render_template(table_name, role.template, n) + f"){cast}"
        if role.kind == "pk":
            return self.key_value(table, column, n)
        if role.kind in ("fk_pick", "fk_identity", "fk_radix"):
            return self._fk_value(table, column, role, n)
        if role.kind == "unique":
            return self.unique_value(table, column, n)
        return self.generic_value(table, column, n)

    def render_template(self, table_name: str, template: str, n: str) -> str:
        def replace(match: re.Match) -> str:
            token = match.group(1)
            if token == "n":
                return f"({n})"
            if token == "salt":
                return str(self.salt(table_name, template[:40]))
            if token.startswith("col:"):
                return self.value(table_name, token[4:], n)
            if token.startswith("rows:"):
                return str(max(self.rows.get(token[5:], 0), 1))
            _, target, m_template = token.split(":", 2)
            parent, parent_column = target.split(".")
            m = self.render_template(table_name, m_template, n)
            return self.value(parent, parent_column, m)

        return _TEMPLATE_RE.sub(replace, template)

    def key_value(self, table: Table, column: Column, n: str) -> str:
        cls = type_class(column)
        if cls == "uuid":
            return f"{H}.uid({n}, {self.salt(table.name, column.name)})"
        if cls == "int":
            stride = self.strides.get(table.name, 1)
            return f"(({n}) * {stride})::{column.type_name}" if stride != 1 else f"({n})::{column.type_name}"
        return self.unique_value(table, column, n)

    def unique_value(self, table: Table, column: Column, n: str) -> str:
        cls = type_class(column)
        if cls == "uuid":
            return f"{H}.uid({n}, {self.salt(table.name, column.name)})"
        if cls == "int":
            return f"({n})::{column.type_name}"
        if cls == "timestamp":
            return f"(timestamptz '2019-01-01 00:00:00+00' + ({n}) * interval '7 seconds')::{column.type_name}"
        if cls == "text":
            name = column.name.lower()
            limit = column.max_length
            if "email" in name:
                expr = f"'user' || ({n}) || '@example.com'"
            else:
                prefix = re.sub(r"[^a-z]", "", name)[:8] or "v"
                if limit is not None and limit < len(prefix) + 11:
                    prefix = prefix[: max(0, limit - 11)]  # the row number needs up to 10 digits and "-"
                expr = f"'{prefix}-' || ({n})" if prefix else f"({n})::text"
            return f"({expr})::{column.type_name}"
        raise SeederSchemaError(f"{table.name}.{column.name}: type {column.type_name} cannot be unique")

    def _fk_value(self, table: Table, column: Column, role: Role, n: str) -> str:
        fk = role.fk
        parent_rows = self.rows.get(fk.ref_table, 0)
        ref_column = fk.ref_columns[fk.columns.index(column.name)]
        settings = self.overrides.get(table.name, TableOverride()).fk.get(fk.columns[0], self._default_fk(table, fk))
        if parent_rows == 0:
            if column.not_null:
                raise SeederSchemaError(f"{table.name}.{column.name}: parent {fk.ref_table} has no rows")
            return f"NULL::{column.type_name}"

        if role.kind == "fk_identity":
            a = permutation_multiplier(parent_rows)
            m = f"((({n}) - 1) * {a} % {parent_rows} + 1)"
        elif role.kind == "fk_radix" and not self.deduplicates(table.name):
            fks = self.analysis(table.name).radix_fks
            sizes = [max(self.rows.get(f.ref_table, 0), 1) for f in fks]
            capacity = prod(sizes)
            a = permutation_multiplier(capacity)
            position = fks.index(fk)
            below = prod(sizes[position + 1 :])
            m = f"(((({n}) - 1) * {a} % {capacity}) / {below} % {sizes[position]} + 1)"
        else:
            salt = self.salt(table.name, fk.name)
            m = f"{H}.pick({n}, {salt}, {parent_rows}, {settings.skew})"

        value = f"({self.value(fk.ref_table, ref_column, m)})::{column.type_name}"
        nullable = all(not table.columns[c].not_null for c in fk.columns)
        if role.kind == "fk_pick" and nullable and settings.null_fraction > 0:
            salt = self.salt(table.name, fk.name, "null")
            value = f"CASE WHEN {H}.r({n}, {salt}) < {settings.null_fraction} THEN NULL ELSE {value} END"
        return value

    @staticmethod
    def _default_fk(table: Table, fk: ForeignKey) -> FkSettings:
        if fk.ref_table == table.name:  # copy_of_id, parent_id: most rows are originals
            return FkSettings(skew=3.0, null_fraction=0.8)
        return FkSettings()

    # ---------- generic values by type and column name ----------

    def generic_value(self, table: Table, column: Column, n: str) -> str:
        salt = self.salt(table.name, column.name)
        r = f"{H}.r({n}, {salt})"
        expr = self._generic_not_null(table, column, n, salt, r)
        if not column.not_null and type_class(column) != "jsonb":
            null_salt = self.salt(table.name, column.name, "null")
            expr = f"CASE WHEN {H}.r({n}, {null_salt}) < 0.15 THEN NULL ELSE {expr} END"
        return f"({expr})::{column.type_name}"

    def _generic_not_null(self, table: Table, column: Column, n: str, salt: int, r: str) -> str:  # noqa: PLR0911, PLR0912
        name = column.name.lower()
        cls = type_class(column)
        if cls == "bool":
            rare = re.search(r"superuser|staff|is_test|deleted|blocked|banned|content_manager|admin", name)
            return f"{r} < {0.02 if rare else 0.5}"
        if cls == "int":
            limit = 32000 if column.base_type == "int2" else None
            if "year" in name:
                expr = f"2018 + floor({r} * 8)"
            elif re.search(r"order|index|position|sort|level|number", name):
                expr = f"floor({r} * 50)"
            elif re.search(r"points|score|count|mistakes|grade|attempt", name):
                expr = f"floor({r} * 20)"
            elif re.search(r"time|duration|seconds|spent", name):
                expr = f"floor({r} * 3600)"
            elif name.endswith("_id") or name in ("yauid", "uid"):
                expr = f"1 + floor({r} * 100000)"
            else:
                expr = f"floor({r} * 1000)"
            return f"least({expr}, {limit})" if limit else expr
        if cls in ("float8", "float4"):
            return f"round(({r} * 100)::numeric, 2)"
        if cls == "numeric":
            max_value = 100
            if column.numeric_precision:
                p, s = column.numeric_precision
                max_value = min(100, 10 ** (p - s) - 1)
            return (
                f"round(({r} * {max_value})::numeric, {column.numeric_precision[1] if column.numeric_precision else 2})"
            )
        if cls in ("timestamp", "date"):
            created = next((c for c in ("date_created", "created_at", "created") if c in table.columns), None)
            later = re.search(r"updat|modif|finish|complet|expir|deadline|end|until|closed|last_", name)
            if created and created != column.name and later:
                base = self.value(table.name, created, n)
                expr = f"{base}::timestamptz + {r} * interval '60 days'"
            else:
                expr = f"{H}.ts({n}, {salt})"
            return f"({expr})::date" if cls == "date" else expr
        if cls == "uuid":
            return f"{H}.uid({n}, {salt})"
        if cls == "enum":
            labels = column.enum_labels
            array = "ARRAY[" + ",".join("'" + x.replace("'", "''") + "'" for x in labels) + "]"
            return f"({array})[1 + floor({r} * {len(labels)})::int]"
        if cls == "text":
            return self._generic_text(column, n, salt, r)
        if cls in {"jsonb", "json"}:
            return self._generic_json(column, n, salt, r)
        if cls == "array":
            elem = column.base_type
            if elem in INT_TYPES:
                return f"ARRAY[1 + floor({r} * 1000)::int, 1 + floor({H}.r({n}, {salt} + 1) * 1000)::int]"
            if elem == "uuid":
                return f"ARRAY[{H}.uid({n}, {salt})]"
            return f"ARRAY['tag_' || floor({r} * 20)::int]"
        if cls == "tstzrange":
            return f"tstzrange({H}.ts({n}, {salt}), {H}.ts({n}, {salt}) + interval '7 days', '[)')"
        if cls == "bytea":
            return f"decode({H}.hex({n}, {salt}, 32), 'hex')"
        if cls == "inet":
            return "'10.0.0.1'"
        if cls == "interval":
            return f"{r} * interval '1 day'"
        raise SeederSchemaError(f"{table.name}.{column.name}: no generator for type {column.type_name}")

    @staticmethod
    def _generic_text(column: Column, n: str, salt: int, r: str) -> str:  # noqa: PLR0912
        name = column.name.lower()
        if name in ("first_name", "name_first") or name.endswith("first_name"):
            expr = f"{H}.first_name({n}, {salt})"
        elif "last_name" in name:
            expr = f"{H}.last_name({n}, {salt})"
        elif "middle_name" in name:
            expr = f"{H}.first_name({n}, {salt}) || 'ович'"
        elif "email" in name:
            expr = f"'user' || ({n}) || '@example.com'"
        elif name in ("username", "login", "nickname") or name.endswith("_login"):
            expr = f"'user_' || ({n})"
        elif "phone" in name:
            expr = f"'+79' || lpad(((hashint8extended({n}, {salt}) & 1073741823) % 1000000000)::text, 9, '0')"
        elif re.search(r"url|link|avatar|image|file|path|cover|icon", name):
            expr = f"'https://cdn.example.com/' || {H}.hex({n}, {salt}, 16) || '.png'"
        elif re.search(r"color", name):
            expr = f"'#' || {H}.hex({n}, {salt}, 6)"
        elif re.search(r"lang|locale", name):
            expr = "'ru'"
        elif re.search(r"status|state|type|kind|category|source|role|mode|service|level|event", name):
            expr = f"'{re.sub(r'[^a-z]', '', name)[:12] or 'v'}_' || floor({r} * 5)::int"
        elif re.search(r"slug|code|key|token|hash|ident|guid|ticket|promo", name):
            expr = f"{H}.hex({n}, {salt}, 16)"
        elif re.search(r"title|name|caption|label|subject", name):
            expr = f"initcap({H}.words({n}, {salt}, 2 + floor({r} * 3)::int)) || ' ' || ({n})"
        elif re.search(r"descr|text|comment|content|body|message|note|answer|info", name):
            expr = f"{H}.words({n}, {salt}, 3 + floor({r} * 12)::int)"
        else:
            expr = f"{H}.hex({n}, {salt}, 12)"
        if column.max_length is not None:
            expr = f"left({expr}, {column.max_length})"
        return expr

    @staticmethod
    def _generic_json(column: Column, n: str, salt: int, r: str) -> str:
        if not column.not_null:
            return f"CASE WHEN {r} < 0.3 THEN NULL ELSE jsonb_build_object('v', floor({r} * 100)::int) END"
        return f"CASE WHEN {r} < 0.5 THEN '{{}}'::jsonb ELSE jsonb_build_object('v', floor({r} * 100)::int) END"
