"""Email you once a day, if tonight looks good for stargazing at your location."""

import json
from datetime import datetime, timedelta
from zoneinfo import ZoneInfo

import pendulum
from airflow.providers.smtp.hooks.smtp import SmtpHook
from airflow.sdk import Variable, dag, task
from airflow.sdk.exceptions import AirflowSkipException

from include.stargazing.alerts import good_night, write_email
from include.stargazing.common import HOME_VARIABLE, INCLUDE, RANKING

LAST_EMAIL_VARIABLE = "stargazing_last_email"


@dag(
    schedule=RANKING,
    start_date=pendulum.datetime(2026, 1, 1),
    catchup=False,
    max_active_runs=1,
    default_args={"retries": 1, "retry_delay": timedelta(minutes=1)},
    tags=["stargazing"],
    doc_md=__doc__,
)
def email_alert():
    @task
    def email_if_good():
        home = Variable.get(HOME_VARIABLE, default=None, deserialize_json=True)
        if not home:
            raise AirflowSkipException("No location yet. Select 'Use my location' on the Stargazing page.")

        now = datetime.now(ZoneInfo(home["tz"]))
        today = now.date().isoformat()
        if Variable.get(LAST_EMAIL_VARIABLE, default=None) == today:
            raise AirflowSkipException("Already sent today's email.")

        night = good_night(json.loads((INCLUDE / "reports" / "latest.json").read_text(encoding="utf-8")), now)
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
