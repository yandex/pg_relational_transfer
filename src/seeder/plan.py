"""How many rows every table gets.

Row counts are given for scale 1.0 and multiplied by a scale factor that the seeder calibrates so that the
whole database reaches the requested size. Small reference tables keep a fixed size. Attempts
(`results_clessonattempt`, split into 219 inheritance children) get their own share of the size budget.
"""

from dataclasses import dataclass, field
import graphlib
from math import prod

from src.seeder.catalog import Catalog, Table
from src.seeder.values import ExpressionBuilder


ATTEMPTS_TABLE = "results_clessonattempt"

# Reference data: does not grow with the database.
FIXED_ROWS: dict[str, int] = {
    "attributes_attributetype": 4,
    "attributes_attribute": 48,
    "attributes_attributeenumvariant": 300,
    "attributes_attributableitem": 5_000,
    "attributes_attributevalue": 20_000,
    "auth_group": 20,
    "auth_permission": 400,
    "django_content_type": 200,
    "django_site": 3,
    "django_migrations": 500,
    "subjects_subject": 30,
    "subjects_educationalgrade": 11,
    "subjects_theme": 3_000,
    "group_levels_grouplevel": 10,
    "courses_progressindicator": 10,
    "certificates_template": 20,
    "mail_emailtemplate": 30,
    "subscriptions_subscription": 60,
    "problems_template": 20,
    "problems_textresourcecontenttype": 10,
    "problems_problemonboarding": 20,
    "microservices_stickersslugsmodel": 10,
    "resources_resourcetag": 100,
    "rewards_reward": 200,
    "quiz_quizsubject": 10,
    "quiz_quiztopic": 30,
    "common_circuitbreakerstate": 20,
    "common_jsonconfig": 20,
    "contacts_school": 5_000,
    "lessons_lessonmeta": 3_000,
    "lessons_lessonnavigation": 500,
    "courses_coursetemplate": 600,
    "containers_coursecontainer": 300,
    "modules_module": 2_000,
    "awards_campaign": 20,
    "awards_campaignaward": 50,
    "crm_salesmanager": 50,
    "staff_notifications_notificationemail": 20,
    "geobase_geobasecachesmodel": 10,
}
# Service tables that matter neither for the transfer tool nor for the size.
SMALL_DEFAULT_ROWS = 100
SMALL_PREFIXES = ("django_celery", "djcelery", "djkombu", "celery_", "_", "clls_for_delete")

# Rows at scale 1.0 for the tables that make up the bulk of the database.
BASE_ROWS: dict[str, int] = {
    "accounts_user": 200_000,
    "accounts_studentprofile": 160_000,
    "accounts_teacherprofile": 20_000,
    "accounts_parentprofile": 20_000,
    "accounts_parentprofile_children": 25_000,
    "accounts_login": 60_000,
    "resources_resource": 40_000,
    "courses_course": 60_000,
    "courses_coursestudent": 600_000,
    "courses_courseteacher": 70_000,
    "courses_courselessonlink": 300_000,
    "courses_deletedcourselessonlink": 30_000,
    "lessons_lesson": 80_000,
    "lessons_lessonproblemlink": 500_000,
    "lessons_lessontheme": 80_000,
    "modules_modulelessonlink": 20_000,
    "problems_problem": 150_000,
    "problems_problemhistory": 60_000,
    "problems_problemtheme": 150_000,
    "problems_problemsolvesession": 150_000,
    "teams_team": 30_000,
    "teams_team_students": 300_000,
    "teams_teacherteam": 35_000,
    "results_courselessonsummary": 700_000,
    "results_courselessonresult": 800_000,
    "results_clessonspenttimeaccumulator": 400_000,
    "results_lessonsummary": 60_000,
    "results_lessonresult": 80_000,
    "results_lessonattempt": 150_000,
    "result_stats_courselessonstudentstat": 300_000,
    "result_stats_studentlplstat": 400_000,
    "result_stats_studentcoursestat": 300_000,
    "result_stats_problemstat": 100_000,
    "result_stats_courselessonstat": 150_000,
    "lesson_assignments_lessonassignment": 200_000,
    "rows_changes_log_rowschangeslog": 300_000,
    "notifications_notification": 150_000,
    "exams_task_attempt_result": 60_000,
}
DEFAULT_BASE_ROWS = 2_000


@dataclass
class Plan:
    rows: dict[str, int]
    strides: dict[str, int] = field(default_factory=dict)
    attempts_rows: int = 0  # target number of attempts, spread over the inheritance children

    @property
    def attempts_per_result(self) -> float:
        results = self.rows.get(ATTEMPTS_PARENT_FK_TABLE, 0)
        return self.attempts_rows / results if results else 0.0


ATTEMPTS_PARENT_FK_TABLE = "results_courselessonresult"


def is_scalable(table: str) -> bool:
    return table not in FIXED_ROWS and not table.startswith(SMALL_PREFIXES)


def base_rows(table: Table) -> int:
    if table.name in FIXED_ROWS:
        return FIXED_ROWS[table.name]
    if table.name.startswith(SMALL_PREFIXES) or not table.primary_key:
        return SMALL_DEFAULT_ROWS
    return BASE_ROWS.get(table.name, DEFAULT_BASE_ROWS)


def make_plan(catalog: Catalog, builder: ExpressionBuilder, scale: float, attempts_rows: int) -> Plan:
    """Row counts for every table, respecting what the data shape allows: a one-to-one table cannot have
    more rows than its parent, a table with unique (a, b) pairs cannot have more rows than |A| * |B|."""
    sorter = graphlib.TopologicalSorter()
    for table in catalog.tables.values():
        sorter.add(table.name, *{fk.ref_table for fk in table.foreign_keys if fk.ref_table != table.name})

    rows: dict[str, int] = {}
    builder.rows = rows
    for name in sorter.static_order():
        table = catalog.tables[name]
        if table.inherits_from is not None or name == ATTEMPTS_TABLE:
            rows[name] = 0
            continue
        count = base_rows(table)
        if is_scalable(name):
            count = max(1, round(count * scale))
        analysis = builder.analysis(name)
        for fk in analysis.identity_fks:
            count = min(count, rows[fk.ref_table])
        if analysis.radix_fks:
            count = min(count, prod(rows[fk.ref_table] for fk in analysis.radix_fks))
        rows[name] = max(count, 0)

    plan = Plan(rows=rows, attempts_rows=attempts_rows)
    plan.strides = _strides_for_routed_keys(catalog, rows)
    builder.strides = plan.strides
    return plan


def _strides_for_routed_keys(catalog: Catalog, rows: dict[str, int]) -> dict[str, int]:
    """Inheritance children of the attempts table each hold a range of result_id. Spreading result ids over
    the whole range fills all children instead of the first few."""
    strides = {}
    for table in catalog.tables.values():
        ranges = [catalog.tables[c].range_check for c in table.children if catalog.tables[c].range_check]
        if not ranges:
            continue
        column = ranges[0][0]
        fk = table.fk_for_column(column)
        if fk is None or not rows.get(fk.ref_table):
            continue
        high = max(r[2] for r in ranges)
        strides[fk.ref_table] = max(1, (high - 1) // rows[fk.ref_table])
    return strides
