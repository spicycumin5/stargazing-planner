"""Rank the next 7 nights whenever the cloud forecast or orbit data is updated."""

import json
import os
from contextlib import closing
from datetime import datetime, timedelta, timezone
from zoneinfo import ZoneInfo

import pendulum
from airflow.providers.postgres.hooks.postgres import PostgresHook
from airflow.sdk import dag, task

from include.stargazing.common import CLOUDS, DB_CONN_ID, INCLUDE, ISS_NORAD_ID, ORBITS, RANKING, all_sites
from include.stargazing.scoring import render_report, score_night


@dag(
    schedule=(CLOUDS | ORBITS),  # either update is enough; use & to wait for both
    start_date=pendulum.datetime(2026, 1, 1),
    catchup=False,
    max_active_runs=1,
    default_args={"retries": 1, "retry_delay": timedelta(seconds=30)},
    tags=["stargazing"],
    doc_md=__doc__,
)
def plan_nights():
    @task
    def list_sites() -> list[dict]:
        return all_sites()

    @task
    def score_site(site: dict, run_id=None):
        from include.stargazing.astronomy import bodies_by_hour, upcoming_nights, visible_passes

        hook = PostgresHook(DB_CONN_ID)
        now = datetime.now(timezone.utc)
        clouds = dict(
            hook.get_records(
                "SELECT valid_hour, cloud_pct FROM cloud_forecast "
                "WHERE site_id = %s AND valid_hour > now() - interval '1 day'",
                parameters=(site["id"],),
            )
        )
        # Pass times drift as orbit data ages, so ignore anything older than 3 days.
        orbit = hook.get_first(
            "SELECT elements FROM satellite_elements "
            "WHERE norad_id = %s AND epoch > now() - interval '3 days' ORDER BY epoch DESC LIMIT 1",
            parameters=(ISS_NORAD_ID,),
        )

        rows = []
        for night, moonlight in upcoming_nights(site, now):
            passes = None
            if orbit:
                visible = [p for p in visible_passes(site, night, json.loads(orbit[0])) if p[0] > now]
                passes = ", ".join(
                    f"{when.astimezone(ZoneInfo(site['tz'])):%H:%M} ({height}°)" for when, height in visible
                )
            score = score_night(moonlight, clouds, has_pass=bool(passes))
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
    def write_report(run_id=None):
        hook = PostgresHook(DB_CONN_ID)
        sites = all_sites()
        names = {site["id"]: site["name"] for site in sites}
        columns = ["site_id", "night", "score", "cloud_pct", "moon_pct", "note", "passes", "hours"]
        records = hook.get_records(
            f"SELECT {', '.join(columns)} FROM night_score WHERE run_id = %s ORDER BY night",
            parameters=(run_id,),
        )
        rows = [dict(zip(columns, record)) for record in records]
        oldest_update = hook.get_first(
            "SELECT min(latest) FROM (SELECT max(source_updated_at) AS latest "
            "FROM cloud_forecast WHERE site_id = ANY(%s) GROUP BY site_id) AS per_site",
            parameters=(list(names),),
        )[0]

        now = datetime.now(timezone.utc)
        reports = INCLUDE / "reports"
        reports.mkdir(exist_ok=True)

        report = render_report([{**row, "site": names[row["site_id"]]} for row in rows], now, oldest_update)
        (reports / "latest.md").write_text(report, encoding="utf-8")
        print(report)

        page_data = {
            "generated": now.isoformat(),
            "forecast_updated": oldest_update and oldest_update.isoformat(),
            "sites": sites,
            "nights": [{**row, "night": row["night"].isoformat(), "hours": json.loads(row["hours"])} for row in rows],
        }
        # Swap the finished file in, so the web page never reads a half-written one.
        unfinished = reports / "latest.json.tmp"
        unfinished.write_text(json.dumps(page_data), encoding="utf-8")
        os.replace(unfinished, reports / "latest.json")

    score_site.expand(site=list_sites()) >> write_report()


plan_nights()
