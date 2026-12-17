"""Save each site's cloud forecast every 6 hours."""

from datetime import timedelta

import pendulum
from airflow.providers.postgres.hooks.postgres import PostgresHook
from airflow.sdk import dag, task

from include.stargazing.common import CLOUDS, DB_CONN_ID, all_sites
from include.stargazing.notify import email_on_failure
from include.stargazing.weather import expand_hours, fetch_grid


@dag(
    schedule="0 */6 * * *",
    start_date=pendulum.datetime(2026, 1, 1),
    catchup=False,
    max_active_runs=1,
    default_args={
        # NWS outages often last minutes, so wait longer each time: about 1, 2, 4 and 8 minutes.
        "retries": 4,
        "retry_delay": timedelta(minutes=1),
        "retry_exponential_backoff": True,
        "max_retry_delay": timedelta(minutes=10),
        "on_failure_callback": email_on_failure,
    },
    tags=["stargazing"],
    doc_md=__doc__,
)
def ingest_weather():
    @task
    def list_sites() -> list[dict]:
        return all_sites()

    @task
    def save_forecast(site: dict):
        grid = fetch_grid(site["lat"], site["lon"])
        rows = [
            (site["id"], hour, cloud_pct, grid["updateTime"])
            for hour, cloud_pct in expand_hours(grid["skyCover"]["values"]).items()
        ]
        # An upsert: rerunning this replaces rows instead of duplicating them.
        PostgresHook(DB_CONN_ID).insert_rows(
            table="cloud_forecast",
            rows=rows,
            target_fields=["site_id", "valid_hour", "cloud_pct", "source_updated_at"],
            replace=True,
            replace_index=["site_id", "valid_hour"],
        )

    # A separate final task, so plan_nights is triggered once rather than once per site.
    # It runs once every site has finished, if at least one succeeded: one failing site
    # shouldn't hold back the others' new forecasts. plan_nights marks the failed site's
    # nights "forecast out of date" once its last forecast gets too old.
    @task(outlets=[CLOUDS], trigger_rule="all_done_min_one_success")
    def announce_update():
        pass

    save_forecast.expand(site=list_sites()) >> announce_update()


ingest_weather()
