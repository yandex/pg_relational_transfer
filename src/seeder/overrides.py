"""Hand-written rules for the Kelvin schema.

The generic generator covers most tables. These rules handle what it cannot infer from the catalog:
multi-column CHECK constraints, exclusion constraints with ranges, and realistic weight of the big jsonb
columns. Templates are SQL with placeholders:

    {n}                      row number
    {salt}                   a salt unique to the template
    {rows:table}             number of rows generated for a table
    {col:column}             value of another column of the same row
    {ref:table.column:EXPR}  value of `column` in row EXPR of another table (EXPR may use the placeholders)

`s.` stands for the helper schema (see sql_helpers.py).
"""

from src.seeder.sql_helpers import HELPER_SCHEMA
from src.seeder.values import FkSettings, TableOverride


def _t(template: str) -> str:
    return template.replace("s.", f"{HELPER_SCHEMA}.")


_ATTEMPT_DATA = _t(
    "jsonb_build_object('answer', jsonb_build_object("
    "'1', s.hexarr({n}, {salt}, 1 + floor(s.r({n}, {salt}) * 3)::int, 12),"
    "'2', s.hex({n}, {salt} + 7, 8)), 'version', 2, 'seconds', floor(s.r({n}, {salt} + 3) * 600)::int)"
)
_ATTEMPT_MARKERS = _t(
    "CASE WHEN s.r({n}, {salt}) < 0.2 THEN NULL ELSE jsonb_build_object("
    "'1', jsonb_build_object('answer_status', jsonb_build_array(floor(s.r({n}, {salt} + 1) * 2)::int),"
    " 'mistakes', floor(s.r({n}, {salt} + 2) * 3)::int, 'max_mistakes', 3,"
    " 'user_answer', s.hexarr({n}, {salt} + 4, 1 + floor(s.r({n}, {salt} + 5) * 2)::int, 10))) END"
)
_PROBLEM_MARKUP = _t(
    "jsonb_build_object("
    "'layout', jsonb_build_array("
    "  jsonb_build_object('kind', 'text', 'content', jsonb_build_object("
    "    'text', s.words({n}, {salt}, 20 + floor(s.r({n}, {salt}) * 40)::int))),"
    "  jsonb_build_object('kind', 'marker', 'content', jsonb_build_object('type', 'field', 'id', 1))),"
    "'answers', jsonb_build_object('1', s.hexarr({n}, {salt} + 1, 1 + floor(s.r({n}, {salt} + 2) * 4)::int, 8)),"
    "'checks', jsonb_build_object('1', jsonb_build_object('type', 'EQUAL', 'sources', jsonb_build_array(1))))"
)
_SUMMARY_DATA = _t(
    "CASE WHEN s.r({n}, {salt}) < 0.3 THEN NULL ELSE jsonb_build_object("
    "'points', floor(s.r({n}, {salt} + 1) * 100)::int, 'problems', s.hexarr({n}, {salt} + 2, "
    "2 + floor(s.r({n}, {salt} + 3) * 6)::int, 6)) END"
)
_INFO = _t(
    "jsonb_build_object('description', s.words({n}, {salt}, 5 + floor(s.r({n}, {salt}) * 20)::int),"
    " 'tags', s.hexarr({n}, {salt} + 1, 1 + floor(s.r({n}, {salt} + 2) * 3)::int, 6))"
)

OVERRIDES: dict[str, TableOverride] = {
    # Attribute types are referenced by literal value in CHECK constraints of attributevalue.
    "attributes_attributetype": TableOverride(
        columns={"slug": "(ARRAY['boolean', 'enum', 'multiple_enum', 'numeric'])[{n}]"},
    ),
    "attributes_attribute": TableOverride(
        columns={"type_id": "{ref:attributes_attributetype.slug:((({n}) - 1) % 4) + 1}"},
    ),
    # Only numeric attributes (every 4th attribute, see above) get values: that satisfies the per-type
    # CHECK constraints, and (attribute, item) pairs are enumerated so all unique indexes hold.
    "attributes_attributevalue": TableOverride(
        skip_unique=True,
        columns={
            "attribute_item_id": (
                "{ref:attributes_attributableitem.id:((({n}) - 1) % {rows:attributes_attributableitem}) + 1}"
            ),
            "attribute_id": (
                "{ref:attributes_attribute.slug:4 * (((({n}) - 1) / {rows:attributes_attributableitem})"
                " % ({rows:attributes_attribute} / 4) + 1)}"
            ),
            "type_id": "'numeric'",
            "numeric_value": _t("round((s.r({n}, {salt}) * 100)::numeric, 2)"),
            "attribute_enum_variant_id": "NULL",
        },
    ),
    "accounts_supportviewaccess": TableOverride(
        columns={
            "valid_during": _t("tstzrange(s.ts({n}, {salt}), s.ts({n}, {salt}) + interval '7 days', '[)')"),
            "revoked_at": "NULL",
            "revoked_by_id": "NULL",
        },
    ),
    "common_circuitbreakerstate": TableOverride(
        columns={
            "state": "'closed'",
            "probe_successes": "0",
            "probe_token": "NULL",
            "open_until": "NULL",
            "lease_until": "NULL",
        },
    ),
    "exams_assignment_settings": TableOverride(
        columns={
            "task_ids": _t("ARRAY[s.uid({n}, {salt}), s.uid({n}, {salt} + 1)]"),
            "variant_id": "NULL",
            "unique_variant_for_each_student": "false",
        },
    ),
    "exams_variant_assignment_job": TableOverride(
        columns={
            "task_ids": _t("ARRAY[s.uid({n}, {salt})]"),
            "exam_numbers_settings": "NULL",
        },
    ),
    "subjects_theme": TableOverride(columns={"is_stack": "{col:level} >= 3"}),
    "teams_exampoints": TableOverride(columns={"points": _t("floor(s.r({n}, {salt}) * 100)")}),
    # Heavy jsonb columns: realistic weight matters for the size of the database.
    "results_clessonattempt": TableOverride(
        columns={
            "data": _ATTEMPT_DATA,
            "markers": _ATTEMPT_MARKERS,
            "tips": _t("CASE WHEN s.r({n}, {salt}) < 0.85 THEN NULL ELSE jsonb_build_array(1) END"),
            "custom_answer": "NULL",
            "comment": _t("CASE WHEN s.r({n}, {salt}) < 0.9 THEN '' ELSE s.words({n}, {salt}, 4) END"),
        },
        fk={"lesson_problem_link_id": FkSettings(skew=1.4)},
    ),
    "results_lessonattempt": TableOverride(columns={"data": _ATTEMPT_DATA, "markers": _ATTEMPT_MARKERS}),
    "problems_problem": TableOverride(columns={"markup": _PROBLEM_MARKUP}),
    "problems_problemhistory": TableOverride(columns={"markup": _PROBLEM_MARKUP}),
    "results_courselessonsummary": TableOverride(columns={"data": _SUMMARY_DATA}),
    "results_lessonsummary": TableOverride(columns={"data": _SUMMARY_DATA}),
    "courses_course": TableOverride(columns={"info": _INFO}),
    "courses_coursetemplate": TableOverride(columns={"info": _INFO}),
    "lessons_lesson": TableOverride(columns={"info": _INFO}),
}
