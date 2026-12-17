"""Email you when a task fails for good, after its retries."""

import logging
from datetime import datetime, timezone

from airflow.sdk import Variable

from include.stargazing.alerts import failure_email

log = logging.getLogger(__name__)

# The day each DAG last sent a failure email: {dag_id: "2026-12-17"}.
SENT_VARIABLE = "stargazing_failure_emails"


def email_on_failure(context) -> None:
    """An on_failure_callback. Sends at most one email a day per DAG, so an outage doesn't flood your inbox."""
    from airflow.providers.smtp.hooks.smtp import SmtpHook

    ti = context["ti"]
    try:
        account = SmtpHook.get_connection("smtp_default")
        if not (account.login and account.password):
            return  # emails aren't set up

        today = datetime.now(timezone.utc).date().isoformat()
        sent = Variable.get(SENT_VARIABLE, default={}, deserialize_json=True)
        if sent.get(ti.dag_id) == today:
            return

        subject, body = failure_email(
            ti.dag_id, ti.task_id, ti.map_index, context.get("run_id"), context.get("exception")
        )
        with SmtpHook("smtp_default") as mail:
            mail.send_email_smtp(to=account.login, from_email=account.login, subject=subject, html_content=body)
        Variable.set(SENT_VARIABLE, {**sent, ti.dag_id: today}, serialize_json=True)
    except Exception:
        # A broken email setup must not hide the original failure.
        log.exception("Couldn't send the failure email")
