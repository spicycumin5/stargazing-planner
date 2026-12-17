"""Decides when tonight is worth an email, and writes it."""

from datetime import datetime, timedelta
from html import escape
from zoneinfo import ZoneInfo

GOOD_SCORE = 70  # out of 100
SEND_FROM, SEND_UNTIL = 8, 22  # local hours
# Don't email from a ranking made this long ago, e.g. when an old plan_nights run is cleared.
MAX_RANKING_AGE = timedelta(hours=6)


def ranking_is_recent(ranked_at: datetime, now: datetime) -> bool:
    return now - ranked_at <= MAX_RANKING_AGE


def good_night(nights: list[dict], now: datetime) -> dict | None:
    """Tonight's forecast at home, if it's good and it's a reasonable time to send an email."""
    if not SEND_FROM <= now.hour < SEND_UNTIL:
        return None
    for night in nights:
        if night["site_id"] == "home" and night["night"] == now.date():
            return night if (night["score"] or 0) >= GOOD_SCORE else None
    return None


def failure_email(dag_id: str, task_id: str, map_index: int, run_id: str, error: BaseException | None) -> tuple[str, str]:
    task = task_id if map_index < 0 else f"{task_id} [{map_index}]"
    lines = [
        f"{dag_id}.{task} failed after its retries, in run {run_id}.",
        f"Error: {error!r}" if error else "No error was recorded.",
        "See the task's log in Airflow at http://localhost:8080.",
    ]
    subject = f"Stargazing pipeline: {dag_id} failed"
    return subject, "".join(f"<p>{escape(line)}</p>" for line in lines)


def write_email(home: dict, night: dict) -> tuple[str, str]:
    start, end = (
        datetime.fromisoformat(night["hours"][i]["time"]).astimezone(ZoneInfo(home["tz"])) for i in (0, -1)
    )
    moon = f"{night['moon_pct']}% moonlight" if night["moon_pct"] else "no moonlight"
    lines = [
        f"Tonight scores {night['score']} out of 100, with {night['cloud_pct']}% cloud and {moon}.",
        f"The sky is fully dark from about {start:%H:%M} to {end + timedelta(hours=1):%H:%M}.",
    ]
    if night["passes"]:
        lines.append(f"Space station visible at {night['passes']}.")
    subject = f"Good stargazing tonight in {home['name']}"
    return subject, "".join(f"<p>{escape(line)}</p>" for line in lines)
