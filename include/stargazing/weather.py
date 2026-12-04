"""Cloud forecasts from the US National Weather Service."""

import re
from datetime import datetime, timedelta

import requests

NWS_URL = "https://api.weather.gov"
HEADERS = {"User-Agent": "stargazing-planner"}

DURATION = re.compile(r"P(?:(\d+)D)?(?:T(?:(\d+)H)?)?$")


def fetch_grid(lat: float, lon: float) -> dict:
    point = _get(f"{NWS_URL}/points/{lat},{lon}")
    return _get(point["properties"]["forecastGridData"])["properties"]


def expand_hours(values: list[dict]) -> dict[datetime, int]:
    """Turn blocks such as '2026-12-11T12:00:00+00:00/PT12H' into hourly values."""
    hourly = {}
    for block in values:
        if block["value"] is None:
            continue
        start, duration = block["validTime"].split("/")
        match = DURATION.match(duration)
        if not match:
            raise ValueError(f"Unexpected NWS duration: {duration}")
        days, hours = (int(part or 0) for part in match.groups())
        for offset in range(days * 24 + hours):
            hourly[datetime.fromisoformat(start) + timedelta(hours=offset)] = round(block["value"])
    return hourly


def _get(url: str) -> dict:
    response = requests.get(url, headers=HEADERS, timeout=30)
    response.raise_for_status()
    return response.json()
