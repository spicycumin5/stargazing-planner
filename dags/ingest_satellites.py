"""Save the space station's latest orbit data once a day."""

import csv
import io
import json
from datetime import timedelta

import pendulum
import requests
from airflow.providers.postgres.hooks.postgres import PostgresHook
from airflow.sdk import dag, task
from airflow.sdk.exceptions import AirflowFailException

from include.stargazing.common import DB_CONN_ID, ISS_NORAD_ID, ORBITS
from include.stargazing.notify import email_on_failure

CELESTRAK_URL = f"https://celestrak.org/NORAD/elements/gp.php?CATNR={ISS_NORAD_ID}&FORMAT=csv"


@dag(
    schedule="@daily",
    start_date=pendulum.datetime(2026, 1, 1),
    catchup=False,
    max_active_runs=1,
    default_args={"retries": 3, "retry_delay": timedelta(minutes=5), "on_failure_callback": email_on_failure},
    tags=["stargazing"],
    doc_md=__doc__,
)
def ingest_satellites():
    @task(outlets=[ORBITS])
    def save_orbit():
        response = requests.get(CELESTRAK_URL, timeout=30, allow_redirects=False)
        # CelesTrak blocks clients that keep asking after an error, so skip the retries.
        if response.status_code != 200:
            raise AirflowFailException(f"CelesTrak returned HTTP {response.status_code}")

        rows = list(csv.DictReader(io.StringIO(response.text)))
        if len(rows) != 1 or "EPOCH" not in rows[0]:
            raise AirflowFailException(f"Unexpected CelesTrak response: {response.text[:200]}")

        PostgresHook(DB_CONN_ID).insert_rows(
            table="satellite_elements",
            rows=[(ISS_NORAD_ID, rows[0]["EPOCH"] + "+00:00", json.dumps(rows[0]))],
            target_fields=["norad_id", "epoch", "elements"],
            replace=True,
            replace_index=["norad_id", "epoch"],
        )

    save_orbit()


ingest_satellites()
