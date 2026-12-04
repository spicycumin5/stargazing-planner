"""Decides when tonight is worth an email, and writes it."""

from datetime import datetime, timedelta
from html import escape
from zoneinfo import ZoneInfo

GOOD_SCORE = 70  # out of 100
SEND_FROM, SEND_UNTIL = 8, 22  # local hours


def good_night(page_data: dict, now: datetime) -> dict | None:
    """Tonight's forecast at home, if it's good and it's a reasonable time to send an email."""
    if not SEND_FROM <= now.hour < SEND_UNTIL:
        return None
    for night in page_data["nights"]:
        if night["site_id"] == "home" and night["night"] == now.date().isoformat():
            return night if (night["score"] or 0) >= GOOD_SCORE else None
    return None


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
