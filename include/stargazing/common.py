"""Names shared by the DAGs."""

import json
from datetime import datetime, timezone
from pathlib import Path

from airflow.sdk import Asset, Variable

INCLUDE = Path(__file__).parents[1]
DB_CONN_ID = "stargazing_db"
ISS_NORAD_ID = 25544

CLOUDS = Asset("stargazing_clouds")
ORBITS = Asset("stargazing_orbits")
RANKING = Asset("stargazing_ranking")

HOME_VARIABLE = "stargazing_home"  # set by "Use my location" on the web page


def load_sites() -> list[dict]:
    return json.loads((INCLUDE / "sites.json").read_text())


def all_sites() -> list[dict]:
    """Your location, if you've set one, then the sites in sites.json. Call this from inside a task."""
    home = Variable.get(HOME_VARIABLE, default=None, deserialize_json=True)
    return ([home] if home else []) + load_sites()


def run_time(dag_run) -> datetime:
    """The time a DAG run stands for, in UTC.

    Every task in the run uses this instead of the clock, so retries and parallel
    tasks agree on what "now" is.
    """
    return datetime.fromtimestamp(dag_run.run_after.timestamp(), timezone.utc)


NIGHT_COLUMNS = ["site_id", "night", "score", "cloud_pct", "moon_pct", "note", "passes", "hours"]


def load_nights(hook, run_id: str, site_id: str | None = None) -> list[dict]:
    """One plan_nights run's scores from the database, oldest night first, with hours as a list."""
    sql = f"SELECT {', '.join(NIGHT_COLUMNS)} FROM night_score WHERE run_id = %s"
    parameters = [run_id]
    if site_id:
        sql += " AND site_id = %s"
        parameters.append(site_id)
    records = hook.get_records(sql + " ORDER BY night", parameters=parameters)
    return [{**dict(zip(NIGHT_COLUMNS, record)), "hours": json.loads(record[-1])} for record in records]
