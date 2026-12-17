-- Runs when the stargazing-db volume is first created, and again whenever you run
-- the setup_database DAG. Keep every statement safe to repeat (IF NOT EXISTS).

CREATE TABLE IF NOT EXISTS cloud_forecast (
    site_id           text        NOT NULL,
    valid_hour        timestamptz NOT NULL,
    cloud_pct         integer     NOT NULL,
    source_updated_at timestamptz NOT NULL,
    PRIMARY KEY (site_id, valid_hour)
);

CREATE TABLE IF NOT EXISTS satellite_elements (
    norad_id integer     NOT NULL,
    epoch    timestamptz NOT NULL,
    elements text        NOT NULL,  -- CelesTrak's CSV row, as JSON
    PRIMARY KEY (norad_id, epoch)
);

CREATE TABLE IF NOT EXISTS night_score (
    run_id    text NOT NULL,
    site_id   text NOT NULL,
    night     date NOT NULL,   -- local date of the evening
    score     integer,         -- NULL when the night can't be scored
    cloud_pct integer,
    moon_pct  integer,
    note      text,            -- why the night wasn't scored
    passes    text,            -- NULL when orbit data is unavailable
    hours     text NOT NULL DEFAULT '[]',  -- hourly detail for the web page, as JSON
    PRIMARY KEY (run_id, site_id, night)
);
