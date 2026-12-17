from datetime import date, datetime, timedelta, timezone

import pytest

from include.stargazing.alerts import failure_email, good_night, ranking_is_recent, write_email
from include.stargazing.astronomy import moonlight_by_dark_hour, upcoming_nights
from include.stargazing.common import load_sites
from include.stargazing.scoring import forecast_is_fresh, render_report, score_night
from include.stargazing.weather import expand_hours

HOURS = [datetime(2026, 12, 5, hour, tzinfo=timezone.utc) for hour in (1, 2, 3)]
NO_MOON = dict.fromkeys(HOURS, 0.0)


def test_expand_hours_handles_blocks_days_and_gaps():
    hourly = expand_hours(
        [
            {"validTime": "2026-12-05T01:00:00+00:00/PT2H", "value": 40},
            {"validTime": "2026-12-05T03:00:00+00:00/PT1H", "value": None},
            {"validTime": "2026-12-05T04:00:00+00:00/P1DT6H", "value": 90},
        ]
    )
    assert hourly[HOURS[0]] == hourly[HOURS[1]] == 40
    assert HOURS[2] not in hourly
    assert len(hourly) == 2 + 30


def test_expand_hours_rejects_unknown_durations():
    with pytest.raises(ValueError):
        expand_hours([{"validTime": "2026-12-05T01:00:00+00:00/PT30M", "value": 40}])


def test_clear_dark_night_scores_100():
    assert score_night(NO_MOON, dict.fromkeys(HOURS, 0), has_pass=False).score == 100


def test_clouds_and_moonlight_lower_the_score():
    assert score_night(NO_MOON, dict.fromkeys(HOURS, 75), has_pass=False).score == 25
    assert score_night(dict.fromkeys(HOURS, 1.0), dict.fromkeys(HOURS, 0), has_pass=False).score == 40


def test_pass_bonus_only_applies_to_clear_nights():
    assert score_night(NO_MOON, dict.fromkeys(HOURS, 20), has_pass=True).score == 85
    assert score_night(NO_MOON, dict.fromkeys(HOURS, 50), has_pass=True).score == 50


def test_missing_cloud_hour_is_not_scored():
    result = score_night(NO_MOON, {HOURS[0]: 0, HOURS[1]: 0}, has_pass=True)
    assert result.score is None
    assert result.note == "not enough data"


def test_out_of_date_forecast_is_not_scored():
    result = score_night(NO_MOON, dict.fromkeys(HOURS, 0), has_pass=False, forecast_fresh=False)
    assert result.score is None
    assert result.note == "forecast out of date"


def test_forecast_freshness():
    now = HOURS[0]
    assert forecast_is_fresh(now - timedelta(hours=6), now)
    assert forecast_is_fresh(now - timedelta(hours=18), now)
    assert not forecast_is_fresh(now - timedelta(hours=19), now)
    assert not forecast_is_fresh(None, now)


def test_report_says_when_passes_are_unavailable():
    row = {"site": "Here", "night": date(2026, 12, 5), "score": 80, "cloud_pct": 20, "moon_pct": 0, "note": None}
    report = render_report([{**row, "passes": None}, {**row, "passes": ""}], HOURS[0], None)
    assert "unavailable" in report
    assert "| none |" in report


def test_moonlight_is_low_at_new_moon_and_high_at_full_moon():
    site = load_sites()[0]
    new_moon = moonlight_by_dark_hour(site, date(2026, 12, 9))
    full_moon = moonlight_by_dark_hour(site, date(2026, 12, 23))
    assert len(new_moon) > 8
    assert max(new_moon.values()) < 0.05
    assert min(full_moon.values()) > 0.9


def test_upcoming_nights_include_the_rest_of_the_current_night():
    site = load_sites()[0]
    two_am = datetime(2026, 12, 5, 7, tzinfo=timezone.utc)  # 2:00 in Pennsylvania
    nights = upcoming_nights(site, two_am)
    assert [night for night, _ in nights] == [date(2026, 12, 4) + timedelta(days=i) for i in range(7)]
    assert min(nights[0][1]) == two_am

    noon = two_am + timedelta(hours=10)
    assert upcoming_nights(site, noon)[0][0] == date(2026, 12, 5)


def test_email_only_for_a_good_night_at_home_during_the_day():
    night = {"site_id": "home", "night": date(2026, 12, 5), "score": 85}
    midday = datetime(2026, 12, 5, 12)
    assert good_night([night], midday) == night
    assert good_night([night], midday.replace(hour=3)) is None
    assert good_night([night], midday + timedelta(days=1)) is None
    assert good_night([{**night, "score": 40}], midday) is None
    assert good_night([{**night, "score": None}], midday) is None
    assert good_night([{**night, "site_id": "joshua-tree"}], midday) is None


def test_email_ignores_old_rankings():
    now = HOURS[0]
    assert ranking_is_recent(now - timedelta(hours=1), now)
    assert not ranking_is_recent(now - timedelta(hours=7), now)


def test_failure_email_names_the_task():
    subject, body = failure_email("ingest_weather", "save_forecast", 2, "manual__x", ValueError("NWS <down>"))
    assert "ingest_weather" in subject
    assert "save_forecast [2]" in body
    assert "&lt;down&gt;" in body  # escaped, since the error text goes into HTML
    _, unmapped = failure_email("plan_nights", "write_report", -1, "manual__x", None)
    assert "write_report failed" in unmapped and "No error was recorded" in unmapped


def test_email_describes_the_night():
    home = {"name": "Flagstaff, AZ", "tz": "America/Phoenix"}
    hours = [{"time": "2026-12-05T02:00:00+00:00"}, {"time": "2026-12-05T12:00:00+00:00"}]
    night = {"score": 85, "cloud_pct": 10, "moon_pct": 0, "passes": "", "hours": hours}
    subject, body = write_email(home, night)
    assert "Flagstaff" in subject
    assert "19:00" in body and "06:00" in body and "no moonlight" in body
