"""Email you once a day, if tonight looks good for stargazing at your location."""

from datetime import datetime, timedelta
from zoneinfo import ZoneInfo

import pendulum
from airflow.providers.postgres.hooks.postgres import PostgresHook
from airflow.providers.smtp.hooks.smtp import SmtpHook
from airflow.sdk import Variable, dag, task
from airflow.sdk.exceptions import AirflowSkipException

from include.stargazing.alerts import good_night, ranking_is_recent, write_email
from include.stargazing.common import DB_CONN_ID, HOME_VARIABLE, RANKING, load_nights
from include.stargazing.notify import email_on_failure

LAST_EMAIL_VARIABLE = "stargazing_last_email"


@dag(
    schedule=RANKING,
    start_date=pendulum.datetime(2026, 1, 1),
    catchup=False,
    max_active_runs=1,
    default_args={"retries": 1, "retry_delay": timedelta(minutes=1), "on_failure_callback": email_on_failure},
    tags=["stargazing"],
    doc_md=__doc__,
)
def email_alert():
    @task
    def email_if_good(triggering_asset_events=None):
        # plan_nights says which of its runs made this ranking, so read exactly that run's scores
        # from the database, rather than whatever file happens to be on this machine.
        events = triggering_asset_events[RANKING] if triggering_asset_events else []
        if not events:
            raise AirflowSkipException("Nothing to check: this runs when plan_nights updates the ranking.")
        ranking = max(events, key=lambda event: event.timestamp).extra
        if "run_id" not in ranking:
            raise AirflowSkipException("This ranking came from an older version of plan_nights.")

        home = Variable.get(HOME_VARIABLE, default=None, deserialize_json=True)
        if not home:
            raise AirflowSkipException("No location yet. Select 'Use my location' on the Stargazing page.")

        now = datetime.now(ZoneInfo(home["tz"]))
        if not ranking_is_recent(datetime.fromisoformat(ranking["ranked_at"]), now):
            raise AirflowSkipException(f"Ranking from {ranking['ranked_at']} is too old to email about.")

        today = now.date().isoformat()
        if Variable.get(LAST_EMAIL_VARIABLE, default=None) == today:
            raise AirflowSkipException("Already sent today's email.")

        night = good_night(load_nights(PostgresHook(DB_CONN_ID), ranking["run_id"], site_id="home"), now)
        if not night:
            raise AirflowSkipException("Tonight isn't good enough, or it's too early or late to email.")

        account = SmtpHook.get_connection("smtp_default")
        if not (account.login and account.password):
            raise AirflowSkipException("Add your email address and app password to the smtp_default connection.")

        subject, body = write_email(home, night)
        with SmtpHook("smtp_default") as mail:
            mail.send_email_smtp(to=account.login, from_email=account.login, subject=subject, html_content=body)
        Variable.set(LAST_EMAIL_VARIABLE, today)

    email_if_good()


email_alert()
