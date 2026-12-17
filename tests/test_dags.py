"""Checks how the DAGs are wired together, without running them."""

import pytest
from airflow.models import DagBag

from include.stargazing.common import CLOUDS, ORBITS, RANKING


@pytest.fixture(scope="module")
def dags():
    bag = DagBag(dag_folder="dags", include_examples=False)
    assert not bag.import_errors
    return bag.dags


def asset_names(dag):
    """The names of the assets that trigger this DAG."""
    return {asset.name for _, asset in dag.timetable.asset_condition.iter_assets()}


def test_every_dag_is_found(dags):
    assert set(dags) == {"ingest_weather", "ingest_satellites", "plan_nights", "email_alert", "setup_database"}


def test_assets_chain_the_dags_together(dags):
    assert asset_names(dags["plan_nights"]) == {CLOUDS.name, ORBITS.name}
    assert asset_names(dags["email_alert"]) == {RANKING.name}
    assert [o.name for o in dags["ingest_weather"].get_task("announce_update").outlets] == [CLOUDS.name]
    assert [o.name for o in dags["plan_nights"].get_task("write_report").outlets] == [RANKING.name]


def test_one_failed_site_doesnt_block_the_weather_update(dags):
    announce = dags["ingest_weather"].get_task("announce_update")
    assert announce.trigger_rule == "all_done_min_one_success"
    assert announce.upstream_task_ids == {"save_forecast"}


def test_plan_nights_order(dags):
    dag = dags["plan_nights"]
    assert dag.get_task("write_report").upstream_task_ids == {"list_sites", "score_site"}
    assert dag.get_task("delete_old_rows").upstream_task_ids == {"write_report"}


def test_scheduled_dags_report_failures(dags):
    for dag_id in ("ingest_weather", "ingest_satellites", "plan_nights", "email_alert"):
        for task in dags[dag_id].tasks:
            assert task.on_failure_callback, f"{dag_id}.{task.task_id} has no failure email"


def test_no_dag_catches_up(dags):
    assert all(not dag.catchup for dag in dags.values())
