# Stargazing planner

Ranks the next 7 nights for stargazing, using Airflow to combine cloud forecasts, moonlight and space station passes.

## Set it up
You need Docker and the [Astro CLI](https://www.astronomer.io/docs/astro/cli/install-cli). No accounts or API keys are required.

1. Copy `.env.example` to `.env`.
2. Run `astro dev start`.
3. In Airflow, turn on the four scheduled DAGs. `email_alert` does nothing until you [set up emails](#get-emails). Leave `setup_database` off: you run it by hand.

## Use it
Start Docker Desktop, then run these from this folder:

| Command | Does |
|---|---|
| `astro dev start` | Starts Airflow at http://localhost:8080 |
| `astro dev pytest` | Runs the tests |
| `astro dev restart` | Applies changes to `Dockerfile`, `requirements.txt` or `.env` |
| `astro dev stop` | Stops Airflow and keeps your data |
| `astro dev kill` | Stops Airflow and **deletes** its data |

Open **Stargazing** in Airflow's sidebar, or go to http://localhost:8080/stargazing/. The same ranking is in `include/reports/latest.md`. Change the locations in `include/sites.json` (US only), then run `ingest_weather`.

## Get emails
You'll get one email a day, only when tonight scores 70 or more at your location. Once this is set up, you'll also get an email when a task fails after its retries, at most one a day per DAG.

1. On the Stargazing page, select **Use my location**.
2. Create a [Google app password](https://myaccount.google.com/apppasswords). This needs 2-Step Verification.
3. In Airflow, go to **Admin > Connections** and edit `smtp_default`. Enter your Gmail address as the login and the app password as the password.

Change the score or sending hours in `include/stargazing/alerts.py`. To stop the emails, pause `email_alert`. To remove your location, delete `stargazing_home` in **Admin > Variables**.

`astro dev kill` deletes these settings. To recreate the connection, use type SMTP, host `smtp.gmail.com`, port 465, and extra `{"disable_tls": true}`.

## How it fits together
- `ingest_weather` runs every 6 hours, and `ingest_satellites` runs daily.
- `plan_nights` has no clock schedule. It runs when either of those updates its data.
- `email_alert` runs whenever `plan_nights` finishes. It reads the scores of the exact `plan_nights` run that triggered it from Postgres. That run's ID travels with the `stargazing_ranking` asset event.
- If one site's forecast download fails, the other sites still update. A site whose forecast is over 18 hours old has its nights marked "forecast out of date" instead of scored, so it can't trigger an email.
- `plan_nights` deletes data older than 7 days at the end of each run.
- Postgres only runs `include/sql/schema.sql` when its volume is first created. After editing the schema, trigger `setup_database` to apply it. Keep every statement safe to repeat, such as `ADD COLUMN IF NOT EXISTS`.
- `plugins/stargazing_ui.py` adds the web page to Airflow. The page itself is in `include/ui/`, and only needs a browser refresh after changes.
- DAG changes are picked up automatically. Schedules only run while Airflow is running.

## Break it on purpose
1. **Retries:** change `NWS_URL` in `include/stargazing/weather.py` to a bad address and run `ingest_weather`. Why doesn't `plan_nights` run?
2. **Safe reruns:** clear a finished `save_forecast` task. Then remove `replace=True` and `replace_index` from its `insert_rows` call and clear it again.
3. **Waiting for both sources:** in `plan_nights`, change `CLOUDS | ORBITS` to `CLOUDS & ORBITS`. How often does it run now?
4. **Passing data:** return `rows` from `save_forecast` and look at the task's XCom tab. Where is that data stored, and what if it were 1,000 times bigger?

**Next feature to try:** add an aurora forecast as a third source.

## License
[MIT](LICENSE). The star data and font have their own licenses, in `include/ui/licenses/`.
