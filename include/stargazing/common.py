"""Names shared by the DAGs."""

import json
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
