"""Rank the next 7 nights whenever the cloud forecast or orbit data is updated."""

import json
import os
from contextlib import closing
from datetime import datetime, timedelta
from zoneinfo import ZoneInfo

import pendulum
from airflow.providers.postgres.hooks.postgres import PostgresHook
from airflow.sdk import dag, task

from include.stargazing.common import (
    CLOUDS,
    DB_CONN_ID,
    INCLUDE,
    ISS_NORAD_ID,
    ORBITS,
    RANKING,
    all_sites,
    load_nights,
    run_time,
)
from include.stargazing.notify import email_on_failure
from include.stargazing.scoring import forecast_is_fresh, render_report, score_night

KEEP_DAYS = 7  # rows older than this are deleted at the end of every run


@dag(
    schedule=(CLOUDS | ORBITS),  # either update is enough; use & to wait for both
    start_date=pendulum.datetime(2026, 1, 1),
    catchup=False,
    max_active_runs=1,
    default_args={"retries": 1, "retry_delay": timedelta(seconds=30), "on_failure_callback": email_on_failure},
    tags=["stargazing"],
    doc_md=__doc__,
)
def plan_nights():
    @task
    def list_sites() -> list[dict]:
        return all_sites()

    @task
    def score_site(site: dict, run_id=None, dag_run=None):
        from include.stargazing.astronomy import bodies_by_hour, upcoming_nights, visible_passes

        hook = PostgresHook(DB_CONN_ID)
        now = run_time(dag_run)
        clouds = dict(
            hook.get_records(
                "SELECT valid_hour, cloud_pct FROM cloud_forecast "
                "WHERE site_id = %s AND valid_hour > %s - interval '1 day'",
                parameters=(site["id"], now),
            )
        )
        # Don't score nights from a forecast that stopped updating, e.g. while the NWS is down.
        updated = hook.get_first(
            "SELECT max(source_updated_at) FROM cloud_forecast WHERE site_id = %s", parameters=(site["id"],)
        )[0]
        fresh = forecast_is_fresh(updated, now)
        # Pass times drift as orbit data ages, so ignore anything older than 3 days.
        orbit = hook.get_first(
            "SELECT elements FROM satellite_elements "
            "WHERE norad_id = %s AND epoch > %s - interval '3 days' ORDER BY epoch DESC LIMIT 1",
            parameters=(ISS_NORAD_ID, now),
        )

        rows = []
        for night, moonlight in upcoming_nights(site, now):
            passes = None
            if orbit:
                visible = [p for p in visible_passes(site, night, json.loads(orbit[0])) if p[0] > now]
                passes = ", ".join(
                    f"{when.astimezone(ZoneInfo(site['tz'])):%H:%M} ({height}°)" for when, height in visible
                )
            score = score_night(moonlight, clouds, has_pass=bool(passes), forecast_fresh=fresh)
            bodies = bodies_by_hour(site, list(moonlight))
            hours = [
                {"time": hour.isoformat(), "cloud": clouds.get(hour), "moon": round(moon, 2), "sky": bodies[hour]}
                for hour, moon in moonlight.items()
            ]
            rows.append((run_id, site["id"], night, *score, passes, json.dumps(hours)))

        # Replace this run's rows in one transaction, so a rerun never leaves duplicates.
        with closing(hook.get_conn()) as conn, conn.cursor() as cursor:
            cursor.execute("DELETE FROM night_score WHERE run_id = %s AND site_id = %s", (run_id, site["id"]))
            cursor.executemany(
                "INSERT INTO night_score (run_id, site_id, night, score, cloud_pct, moon_pct, note, passes, hours) "
                "VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s)",
                rows,
            )
            conn.commit()

    @task(outlets=[RANKING])
    def write_report(sites: list[dict], run_id=None, dag_run=None, outlet_events=None):
        # Use the sites this run scored, not a fresh lookup that could have changed since.
        hook = PostgresHook(DB_CONN_ID)
        names = {site["id"]: site["name"] for site in sites}
        rows = load_nights(hook, run_id)
        oldest_update = hook.get_first(
            "SELECT min(latest) FROM (SELECT max(source_updated_at) AS latest "
            "FROM cloud_forecast WHERE site_id = ANY(%s) GROUP BY site_id) AS per_site",
            parameters=(list(names),),
        )[0]
        ranked_at = run_time(dag_run)

        # Tell email_alert exactly which run made this ranking, so it reads the same scores.
        outlet_events[RANKING].extra = {"run_id": run_id, "ranked_at": ranked_at.isoformat()}

        reports = INCLUDE / "reports"
        reports.mkdir(exist_ok=True)
        latest = reports / "latest.json"
        # Rerunning an old run mustn't replace a newer report on the web page.
        if latest.exists():
            current = datetime.fromisoformat(json.loads(latest.read_text(encoding="utf-8"))["generated"])
            if current > ranked_at:
                print(f"Kept the newer report from {current:%b %d %H:%M} UTC.")
                return

        report = render_report([{**row, "site": names[row["site_id"]]} for row in rows], ranked_at, oldest_update)
        (reports / "latest.md").write_text(report, encoding="utf-8")
        print(report)

        page_data = {
            "generated": ranked_at.isoformat(),
            "forecast_updated": oldest_update and oldest_update.isoformat(),
            "sites": sites,
            "nights": [{**row, "night": row["night"].isoformat()} for row in rows],
        }
        # Swap the finished file in, so the web page never reads a half-written one.
        unfinished = reports / "latest.json.tmp"
        unfinished.write_text(json.dumps(page_data), encoding="utf-8")
        os.replace(unfinished, latest)

    @task
    def delete_old_rows():
        """Keep the tables from growing forever: every run adds a new set of night scores."""
        cutoff = (KEEP_DAYS,)
        hook = PostgresHook(DB_CONN_ID)
        hook.run("DELETE FROM night_score WHERE night < current_date - %s", parameters=cutoff)
        hook.run("DELETE FROM cloud_forecast WHERE valid_hour < now() - make_interval(days => %s)", parameters=cutoff)
        # Scoring ignores orbit data older than 3 days, so older rows are never read again.
        hook.run("DELETE FROM satellite_elements WHERE epoch < now() - make_interval(days => %s)", parameters=cutoff)

    sites = list_sites()
    score_site.expand(site=sites) >> write_report(sites) >> delete_old_rows()


plan_nights()
