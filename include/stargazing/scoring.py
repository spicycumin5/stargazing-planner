"""Night scores and the Markdown report."""

from datetime import datetime, timedelta
from statistics import mean
from typing import NamedTuple

MOON_PENALTY = 0.6  # a full moon up all night removes 60% of the score
PASS_BONUS = 5
CLEAR_SKY_PCT = 30
# ingest_weather runs every 6 hours, and NWS's own update time can lag by a few hours,
# so this allows about two failed runs before nights stop being scored.
MAX_FORECAST_AGE = timedelta(hours=18)


class Score(NamedTuple):
    score: int | None
    cloud_pct: int | None
    moon_pct: int | None
    note: str | None


def forecast_is_fresh(updated: datetime | None, now: datetime) -> bool:
    """Whether a site's cloud forecast is recent enough to score nights with."""
    return updated is not None and now - updated <= MAX_FORECAST_AGE


def score_night(
    moonlight: dict[datetime, float], clouds: dict[datetime, int], has_pass: bool, forecast_fresh: bool = True
) -> Score:
    if not moonlight:
        return Score(None, None, None, "no full darkness")
    if not forecast_fresh:
        return Score(None, None, None, "forecast out of date")
    if any(hour not in clouds for hour in moonlight):
        return Score(None, None, None, "not enough data")

    cloud_pct = mean(clouds[hour] for hour in moonlight)
    moon = mean(moonlight.values())
    score = (100 - cloud_pct) * (1 - MOON_PENALTY * moon)
    if has_pass and cloud_pct < CLEAR_SKY_PCT:
        score = min(100, score + PASS_BONUS)
    return Score(round(score), round(cloud_pct), round(moon * 100), None)


def render_report(rows: list[dict], generated: datetime, forecast_updated: datetime | None) -> str:
    """Rows need: site, night, score, cloud_pct, moon_pct, note, passes."""
    updated = f"{forecast_updated:%b %d %H:%M} UTC" if forecast_updated else "never"
    lines = [
        "# Best nights for stargazing",
        "",
        f"Generated {generated:%b %d %H:%M} UTC. Oldest cloud forecast used: {updated}.",
        "",
        "| Score | Night | Site | Cloud | Moonlight | Space station passes (local time) |",
        "|---:|---|---|---:|---:|---|",
    ]
    ranked = sorted(rows, key=lambda r: (r["score"] is None, -(r["score"] or 0), r["night"], r["site"]))
    for row in ranked:
        passes = "unavailable" if row["passes"] is None else row["passes"] or "none"
        night = f"{row['night']:%a %b %d}"
        if row["score"] is None:
            lines.append(f"| – | {night} | {row['site']} | {row['note']} | | {passes} |")
        else:
            lines.append(
                f"| {row['score']} | {night} | {row['site']} | {row['cloud_pct']}% | {row['moon_pct']}% | {passes} |"
            )
    return "\n".join(lines) + "\n"
