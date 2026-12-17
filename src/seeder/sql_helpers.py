"""Helper SQL functions used inside generated INSERT ... SELECT statements.

All randomness is a pure function of (row number, salt), so the same seed gives the same database no matter
how the work is split between parallel workers. The functions are simple SQL functions, so PostgreSQL inlines
them into the calling query.
"""

HELPER_SCHEMA = "seed_util"

_FIRST_NAMES = [
    "Александр",
    "Мария",
    "Иван",
    "Анна",
    "Дмитрий",
    "Елена",
    "Сергей",
    "Ольга",
    "Андрей",
    "Наталья",
    "Алексей",
    "Ирина",
    "Михаил",
    "Татьяна",
    "Никита",
    "Светлана",
    "Егор",
    "Ксения",
    "Артём",
    "Полина",
    "Максим",
    "Дарья",
    "Кирилл",
    "Виктория",
    "Илья",
    "Алиса",
    "Роман",
    "Вероника",
    "Тимофей",
    "София",
    "Глеб",
    "Арина",
]
_LAST_NAMES = [
    "Иванов",
    "Смирнов",
    "Кузнецов",
    "Попов",
    "Васильев",
    "Петров",
    "Соколов",
    "Михайлов",
    "Новиков",
    "Фёдоров",
    "Морозов",
    "Волков",
    "Алексеев",
    "Лебедев",
    "Семёнов",
    "Егоров",
    "Павлов",
    "Козлов",
    "Степанов",
    "Николаев",
    "Орлов",
    "Андреев",
    "Макаров",
    "Никитин",
    "Захаров",
    "Зайцев",
    "Соловьёв",
    "Борисов",
    "Яковлев",
    "Григорьев",
    "Романов",
    "Воробьёв",
]
_WORDS = [
    "урок",
    "задача",
    "ответ",
    "решение",
    "тема",
    "класс",
    "курс",
    "проверка",
    "оценка",
    "домашнее",
    "задание",
    "алгебра",
    "геометрия",
    "чтение",
    "русский",
    "язык",
    "математика",
    "окружающий",
    "мир",
    "информатика",
    "дроби",
    "уравнение",
    "текст",
    "правило",
    "пример",
    "контрольная",
    "работа",
    "вариант",
    "учитель",
    "ученик",
    "школа",
    "четверть",
]


def _array_literal(values: list[str]) -> str:
    return "ARRAY[" + ",".join("'" + v.replace("'", "''") + "'" for v in values) + "]::text[]"


def helper_functions_sql() -> str:
    s = HELPER_SCHEMA
    return f"""
DROP SCHEMA IF EXISTS {s} CASCADE;
CREATE SCHEMA {s};

-- uniform double in [0, 1)
CREATE FUNCTION {s}.r(n bigint, salt bigint) RETURNS double precision
LANGUAGE sql IMMUTABLE PARALLEL SAFE AS
$$ SELECT (hashint8extended(n, salt) & 9007199254740991)::double precision / 9007199254740992.0 $$;

-- integer in [1, cnt]; skew > 1 makes low numbers more frequent (a few "hub" parents get many children)
CREATE FUNCTION {s}.pick(n bigint, salt bigint, cnt bigint, skew double precision) RETURNS bigint
LANGUAGE sql IMMUTABLE PARALLEL SAFE AS
$$ SELECT least(cnt, 1 + floor(cnt * power({s}.r(n, salt), skew))::bigint) $$;

CREATE FUNCTION {s}.uid(n bigint, salt bigint) RETURNS uuid
LANGUAGE sql IMMUTABLE PARALLEL SAFE AS
$$ SELECT md5(salt::text || ':' || n::text)::uuid $$;

-- up to 128 hex characters
CREATE FUNCTION {s}.hex(n bigint, salt bigint, len integer) RETURNS text
LANGUAGE sql IMMUTABLE PARALLEL SAFE AS
$$ SELECT left(encode(sha512(int8send(n) || int8send(salt)), 'hex'), len) $$;

-- timestamp between 2019-01-01 and roughly the end of 2025
CREATE FUNCTION {s}.ts(n bigint, salt bigint) RETURNS timestamptz
LANGUAGE sql IMMUTABLE PARALLEL SAFE AS
$$ SELECT timestamptz '2019-01-01 00:00:00+00' + {s}.r(n, salt) * interval '2550 days' $$;

CREATE FUNCTION {s}.first_name(n bigint, salt bigint) RETURNS text
LANGUAGE sql IMMUTABLE PARALLEL SAFE AS
$$ SELECT ({_array_literal(_FIRST_NAMES)})[1 + (hashint8extended(n, salt) & 1023) % {len(_FIRST_NAMES)}] $$;

CREATE FUNCTION {s}.last_name(n bigint, salt bigint) RETURNS text
LANGUAGE sql IMMUTABLE PARALLEL SAFE AS
$$ SELECT ({_array_literal(_LAST_NAMES)})[1 + (hashint8extended(n, salt) & 1023) % {len(_LAST_NAMES)}] $$;

-- a few words of text
CREATE FUNCTION {s}.words(n bigint, salt bigint, cnt integer) RETURNS text
LANGUAGE sql IMMUTABLE PARALLEL SAFE AS
$$ SELECT array_to_string(ARRAY(
       SELECT ({_array_literal(_WORDS)})[1 + (hashint8extended(n * 64 + i, salt) & 1023) % {len(_WORDS)}]
       FROM generate_series(1, greatest(cnt, 1)) i), ' ') $$;

-- jsonb array of cnt short hex strings: a cheap way to give a jsonb column realistic weight
CREATE FUNCTION {s}.hexarr(n bigint, salt bigint, cnt integer, len integer) RETURNS jsonb
LANGUAGE sql IMMUTABLE PARALLEL SAFE AS
$$ SELECT coalesce(jsonb_agg({s}.hex(n * 64 + i, salt, len)), '[]'::jsonb)
   FROM generate_series(1, cnt) i $$;
"""


def drop_helpers_sql() -> str:
    return f"DROP SCHEMA IF EXISTS {HELPER_SCHEMA} CASCADE;"
