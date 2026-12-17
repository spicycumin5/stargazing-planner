"""Apply include/sql/schema.sql to the stargazing database. Run it by hand after editing the schema.

Postgres only runs schema.sql by itself when the database volume is first created, so
without this, a schema change would need `astro dev kill`, which deletes all your data.
"""

import pendulum
from airflow.providers.postgres.hooks.postgres import PostgresHook
from airflow.sdk import dag, task

from include.stargazing.common import DB_CONN_ID, INCLUDE


@dag(
    schedule=None,
    start_date=pendulum.datetime(2026, 1, 1),
    catchup=False,
    tags=["stargazing"],
    doc_md=__doc__,
)
def setup_database():
    @task
    def apply_schema():
        PostgresHook(DB_CONN_ID).run((INCLUDE / "sql" / "schema.sql").read_text(encoding="utf-8"))

    apply_schema()


setup_database()
