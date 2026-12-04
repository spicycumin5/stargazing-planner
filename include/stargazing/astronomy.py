"""Darkness, moonlight and satellite passes, calculated with Skyfield.

Importing this module loads a 17 MB data file, so import it inside tasks rather
than at the top of a DAG file, which Airflow re-reads constantly.
"""

from datetime import date, datetime, time, timedelta, timezone
from zoneinfo import ZoneInfo

from skyfield import almanac
from skyfield.api import EarthSatellite, Loader, wgs84

load = Loader("/usr/local/airflow/ephemeris")  # downloaded in the Dockerfile
ts = load.timescale()
eph = load("de421.bsp")

BODIES = {
    "Moon": "moon",
    "Venus": "venus",
    "Mars": "mars",
    "Jupiter": "jupiter barycenter",
    "Saturn": "saturn barycenter",
}


def upcoming_nights(site: dict, now: datetime, count: int = 7) -> list[tuple[date, dict[datetime, float]]]:
    """The next nights, starting with tonight or whatever remains of the current night."""
    first = (now.astimezone(ZoneInfo(site["tz"])) - timedelta(hours=12)).date()
    remaining = {
        hour: moon
        for hour, moon in moonlight_by_dark_hour(site, first).items()
        if hour > now - timedelta(hours=1)
    }
    nights = [(first, remaining)] if remaining else []
    night = first
    while len(nights) < count:
        night += timedelta(days=1)
        nights.append((night, moonlight_by_dark_hour(site, night)))
    return nights


def moonlight_by_dark_hour(site: dict, night: date) -> dict[datetime, float]:
    """Each fully dark hour, with moonlight from 0 (none) to 1 (full moon in the sky)."""
    start = _local_noon(site, night)
    hours = [start + timedelta(hours=i) for i in range(24)]
    t = ts.from_datetimes([hour + timedelta(minutes=30) for hour in hours])
    sky = (eph["earth"] + _place(site)).at(t)
    sun = sky.observe(eph["sun"]).apparent().altaz()[0].degrees
    moon = sky.observe(eph["moon"]).apparent().altaz()[0].degrees
    lit = almanac.fraction_illuminated(eph, "moon", t)
    return {
        hour: float(lit[i]) if moon[i] > 0 else 0.0
        for i, hour in enumerate(hours)
        if sun[i] < -18
    }


def bodies_by_hour(site: dict, hours: list[datetime]) -> dict[datetime, list]:
    """The Moon and bright planets that are up: name, height and compass direction in degrees."""
    up = {hour: [] for hour in hours}
    if not hours:
        return up
    sky = (eph["earth"] + _place(site)).at(ts.from_datetimes(hours))
    for name, target in BODIES.items():
        height, direction, _ = sky.observe(eph[target]).apparent().altaz()
        for i, hour in enumerate(hours):
            if height.degrees[i] > 0:
                up[hour].append([name, round(float(height.degrees[i])), round(float(direction.degrees[i]))])
    return up


def visible_passes(site: dict, night: date, elements: dict) -> list[tuple[datetime, int]]:
    """Peak time and height in degrees of each pass that is sunlit against a dark sky."""
    satellite = EarthSatellite.from_omm(ts, elements)
    place = _place(site)
    start = _local_noon(site, night)
    times, events = satellite.find_events(
        place, ts.from_datetime(start), ts.from_datetime(start + timedelta(days=1)), altitude_degrees=20
    )
    passes = []
    for t, event in zip(times, events):
        if event != 1:  # 1 is the highest point of the pass
            continue
        sun = (eph["earth"] + place).at(t).observe(eph["sun"]).apparent().altaz()[0].degrees
        if sun < -6 and satellite.at(t).is_sunlit(eph):
            passes.append((t.utc_datetime(), round((satellite - place).at(t).altaz()[0].degrees)))
    return passes


def _place(site: dict):
    return wgs84.latlon(site["lat"], site["lon"], elevation_m=site["elevation_m"])


def _local_noon(site: dict, day: date) -> datetime:
    return datetime.combine(day, time(12), ZoneInfo(site["tz"])).astimezone(timezone.utc)
