-- Warehouse schema for the transit track.
--
--   staging.*  : written by Spark (JDBC, overwrite) for one service date
--   dwh.*      : star schema, loaded from staging by an idempotent SQL merge
--
-- Grain of the facts:
--   dwh.fact_ride        one planned GTFS ride (executed or missed) on a service date
--   dwh.agg_line_daily   one line on a service date

-- The ETL role owns everything it writes; the analyst role can only read the star schema.
REVOKE ALL ON SCHEMA public FROM PUBLIC;
CREATE SCHEMA staging AUTHORIZATION etl_writer;
CREATE SCHEMA dwh AUTHORIZATION etl_writer;
SET ROLE etl_writer;

-- ---------------------------------------------------------------- dimensions
CREATE TABLE dwh.dim_date (
    date_key      integer PRIMARY KEY,          -- yyyymmdd
    full_date     date    NOT NULL UNIQUE,
    day_of_week   smallint NOT NULL,            -- 1 = Sunday ... 7 = Saturday (Israel week)
    day_name      text    NOT NULL,
    is_weekend    boolean NOT NULL,             -- Friday / Saturday
    month         smallint NOT NULL,
    year          smallint NOT NULL
);

CREATE TABLE dwh.dim_operator (
    operator_key  integer PRIMARY KEY,          -- GTFS / SIRI operator_ref
    operator_name text    NOT NULL,
    updated_at    timestamptz NOT NULL DEFAULT now()
);

CREATE TABLE dwh.dim_line (
    line_key        integer PRIMARY KEY,        -- GTFS line_ref (one direction/alternative of a route)
    operator_key    integer NOT NULL REFERENCES dwh.dim_operator (operator_key),
    line_number     text    NOT NULL,           -- route_short_name, e.g. "96"
    route_name      text,
    route_mkt       text,                       -- Ministry of Transport line id
    route_direction text,
    updated_at      timestamptz NOT NULL DEFAULT now()
);

-- ---------------------------------------------------------------- facts
CREATE TABLE dwh.fact_ride (
    gtfs_ride_id          bigint  PRIMARY KEY,
    date_key              integer NOT NULL REFERENCES dwh.dim_date (date_key),
    line_key              integer NOT NULL REFERENCES dwh.dim_line (line_key),
    operator_key          integer NOT NULL REFERENCES dwh.dim_operator (operator_key),
    planned_start         timestamptz NOT NULL,
    planned_end           timestamptz,
    planned_duration_min  numeric(6, 1),
    planned_start_hour    smallint NOT NULL,     -- local (Asia/Jerusalem) hour, for peak analysis
    is_executed           boolean NOT NULL,
    siri_ride_id          bigint,
    vehicle_ref           text,
    actual_duration_min   numeric(6, 1),
    duration_delta_min    numeric(6, 1),         -- actual - planned; > 0 = slower than planned
    duration_outlier      boolean NOT NULL DEFAULT false,  -- SIRI duration implausible, not used
    loaded_at             timestamptz NOT NULL DEFAULT now(),
    CHECK (is_executed OR siri_ride_id IS NULL)
);

CREATE TABLE dwh.agg_line_daily (
    date_key              integer NOT NULL REFERENCES dwh.dim_date (date_key),
    line_key              integer NOT NULL REFERENCES dwh.dim_line (line_key),
    operator_key          integer NOT NULL REFERENCES dwh.dim_operator (operator_key),
    planned_rides         integer NOT NULL,
    executed_rides        integer NOT NULL,
    missed_rides          integer NOT NULL,
    missed_pct            numeric(5, 2) NOT NULL,
    avg_duration_delta_min numeric(6, 1),
    gps_pings             integer NOT NULL DEFAULT 0,
    avg_speed_kmh         numeric(5, 1),
    stopped_pct           numeric(5, 2),
    loaded_at             timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (date_key, line_key),
    CHECK (executed_rides + missed_rides = planned_rides),
    CHECK (missed_pct BETWEEN 0 AND 100)
);

-- ---------------------------------------------------------------- indexes (bonus 9)
-- Facts are queried by day, by line within a day, and by operator; FK columns are not
-- indexed automatically in Postgres. See docs/performance.md for EXPLAIN ANALYZE.
CREATE INDEX ix_fact_ride_date_line   ON dwh.fact_ride (date_key, line_key);
CREATE INDEX ix_fact_ride_operator    ON dwh.fact_ride (operator_key, date_key);
CREATE INDEX ix_fact_ride_missed      ON dwh.fact_ride (date_key) WHERE NOT is_executed;
CREATE INDEX ix_agg_line_daily_oper   ON dwh.agg_line_daily (operator_key, date_key);
CREATE INDEX ix_dim_line_operator     ON dwh.dim_line (operator_key);

-- ---------------------------------------------------------------- reporting views
CREATE VIEW dwh.v_operator_daily AS
SELECT d.full_date,
       o.operator_name,
       sum(a.planned_rides)                                        AS planned_rides,
       sum(a.missed_rides)                                         AS missed_rides,
       round(100.0 * sum(a.missed_rides) / nullif(sum(a.planned_rides), 0), 2) AS missed_pct,
       round(avg(a.avg_duration_delta_min), 1)                     AS avg_duration_delta_min
FROM dwh.agg_line_daily a
JOIN dwh.dim_date d     USING (date_key)
JOIN dwh.dim_operator o USING (operator_key)
GROUP BY d.full_date, o.operator_name;

CREATE VIEW dwh.v_worst_lines AS
SELECT d.full_date, o.operator_name, l.line_number, l.route_name,
       a.planned_rides, a.missed_rides, a.missed_pct, a.avg_duration_delta_min, a.avg_speed_kmh
FROM dwh.agg_line_daily a
JOIN dwh.dim_date d     USING (date_key)
JOIN dwh.dim_line l     USING (line_key)
JOIN dwh.dim_operator o ON o.operator_key = a.operator_key
WHERE a.planned_rides >= 5;


-- ---------------------------------------------------------------- stop-level delays
CREATE TABLE dwh.dim_stop (
    stop_key      integer PRIMARY KEY,          -- Ministry of Transport stop code (stable across days)
    stop_name     text    NOT NULL,
    city          text,
    lat           numeric(9, 6),
    lon           numeric(9, 6),
    updated_at    timestamptz NOT NULL DEFAULT now()
);

CREATE TABLE dwh.fact_ride_stop (
    gtfs_ride_stop_id     bigint  PRIMARY KEY,
    gtfs_ride_id          bigint  NOT NULL REFERENCES dwh.fact_ride (gtfs_ride_id),
    date_key              integer NOT NULL REFERENCES dwh.dim_date (date_key),
    line_key              integer NOT NULL REFERENCES dwh.dim_line (line_key),
    operator_key          integer NOT NULL REFERENCES dwh.dim_operator (operator_key),
    stop_key              integer NOT NULL REFERENCES dwh.dim_stop (stop_key),
    stop_sequence         smallint NOT NULL,
    planned_arrival       timestamptz NOT NULL,
    planned_arrival_hour  smallint NOT NULL,     -- local (Asia/Jerusalem) hour
    actual_arrival        timestamptz,
    gps_distance_m        numeric(6, 1),
    arrival_delay_min     numeric(6, 1),         -- actual - planned; > 0 = late
    is_observed           boolean NOT NULL,
    delay_outlier         boolean NOT NULL DEFAULT false,
    loaded_at             timestamptz NOT NULL DEFAULT now(),
    CHECK (NOT is_observed OR actual_arrival IS NOT NULL)
);

CREATE TABLE dwh.agg_stop_daily (
    date_key              integer NOT NULL REFERENCES dwh.dim_date (date_key),
    line_key              integer NOT NULL REFERENCES dwh.dim_line (line_key),
    operator_key          integer NOT NULL REFERENCES dwh.dim_operator (operator_key),
    stop_key              integer NOT NULL REFERENCES dwh.dim_stop (stop_key),
    planned_stops         integer NOT NULL,
    observed_stops        integer NOT NULL,
    valid_delay_stops     integer NOT NULL,
    avg_delay_min         numeric(6, 1),
    p90_delay_min         numeric(6, 1),
    on_time_pct           numeric(5, 2),         -- % of valid stops within [-2, +5] min
    late_5m_pct           numeric(5, 2),         -- % of valid stops > 5 min late
    loaded_at             timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (date_key, line_key, stop_key),
    CHECK (observed_stops <= planned_stops),
    CHECK (valid_delay_stops <= observed_stops)
);

CREATE INDEX ix_fact_ride_stop_date_line ON dwh.fact_ride_stop (date_key, line_key);
CREATE INDEX ix_fact_ride_stop_stop      ON dwh.fact_ride_stop (stop_key, date_key);
CREATE INDEX ix_fact_ride_stop_late      ON dwh.fact_ride_stop (date_key, line_key)
    WHERE arrival_delay_min > 5;
CREATE INDEX ix_agg_stop_daily_stop      ON dwh.agg_stop_daily (stop_key, date_key);

CREATE VIEW dwh.v_stop_delays AS
SELECT d.full_date,
       o.operator_name,
       l.line_number,
       l.route_name,
       s.stop_key AS stop_code,
       s.stop_name,
       s.city,
       s.lat,
       s.lon,
       a.planned_stops,
       a.observed_stops,
       a.valid_delay_stops,
       a.avg_delay_min,
       a.p90_delay_min,
       a.on_time_pct,
       a.late_5m_pct
FROM dwh.agg_stop_daily a
JOIN dwh.dim_date d     USING (date_key)
JOIN dwh.dim_line l     USING (line_key)
JOIN dwh.dim_operator o ON o.operator_key = a.operator_key
JOIN dwh.dim_stop s     USING (stop_key)
WHERE a.valid_delay_stops >= 5;

-- ---------------------------------------------------------------- security (bonus 10)
RESET ROLE;
GRANT USAGE ON SCHEMA dwh TO analyst_ro;
GRANT SELECT ON ALL TABLES IN SCHEMA dwh TO analyst_ro;
ALTER DEFAULT PRIVILEGES FOR ROLE etl_writer IN SCHEMA dwh GRANT SELECT ON TABLES TO analyst_ro;
-- analyst_ro gets no access to staging and cannot write anywhere.

