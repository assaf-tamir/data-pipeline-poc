"""Data quality checks on the warehouse after the Spark load, run as the last DAG task.

Each check is a query that returns the number of violating rows; anything above zero fails
the task (and therefore the DAG run), so bad data is visible in Airflow instead of on a
dashboard.
"""

from __future__ import annotations

import logging
from dataclasses import dataclass
from datetime import date

log = logging.getLogger("batch.quality")


@dataclass(frozen=True)
class Check:
    name: str
    sql: str  # must return a single integer: the number of violations


def date_key(day: date) -> int:
    return int(day.strftime("%Y%m%d"))


CHECKS = [
    Check(
        "fact_ride has rows for the day",
        "SELECT CASE WHEN count(*) = 0 THEN 1 ELSE 0 END "
        "FROM dwh.fact_ride WHERE date_key = %(dk)s",
    ),
    Check(
        "agg_line_daily has rows for the day",
        "SELECT CASE WHEN count(*) = 0 THEN 1 ELSE 0 END "
        "FROM dwh.agg_line_daily WHERE date_key = %(dk)s",
    ),
    Check(
        "agg planned/executed match fact_ride per line",
        """
        SELECT count(*) FROM dwh.agg_line_daily a
        FULL JOIN (
            SELECT line_key, count(*) AS planned, count(*) FILTER (WHERE is_executed) AS executed
            FROM dwh.fact_ride WHERE date_key = %(dk)s GROUP BY line_key
        ) f ON f.line_key = a.line_key AND a.date_key = %(dk)s
        WHERE (a.date_key = %(dk)s OR a.date_key IS NULL)
          AND (a.planned_rides IS DISTINCT FROM f.planned
               OR a.executed_rides IS DISTINCT FROM f.executed)
        """,
    ),
    Check(
        "executed rides have a SIRI ride and a plausible duration",
        """
        SELECT count(*) FROM dwh.fact_ride
        WHERE date_key = %(dk)s AND is_executed
          AND (siri_ride_id IS NULL
               OR actual_duration_min IS NOT NULL AND actual_duration_min NOT BETWEEN 0 AND 600)
        """,
    ),
    Check(
        "planned rides start on the service day (local time, incl. night tail)",
        """
        SELECT count(*) FROM dwh.fact_ride f JOIN dwh.dim_date d USING (date_key)
        WHERE f.date_key = %(dk)s
          AND (f.planned_start AT TIME ZONE 'Asia/Jerusalem')::date
              NOT BETWEEN d.full_date AND d.full_date + 1
        """,
    ),
    Check(
        "agg_stop_daily counts match fact_ride_stop",
        """
        SELECT count(*) FROM dwh.agg_stop_daily a
        FULL JOIN (
            SELECT line_key, stop_key,
                   count(*) AS planned,
                   count(*) FILTER (WHERE is_observed) AS observed,
                   count(arrival_delay_min) AS valid_delays
            FROM dwh.fact_ride_stop WHERE date_key = %(dk)s
            GROUP BY line_key, stop_key
        ) f ON f.line_key = a.line_key AND f.stop_key = a.stop_key AND a.date_key = %(dk)s
        WHERE (a.date_key = %(dk)s OR a.date_key IS NULL)
          AND (a.planned_stops IS DISTINCT FROM f.planned
               OR a.observed_stops IS DISTINCT FROM f.observed
               OR a.valid_delay_stops IS DISTINCT FROM f.valid_delays)
        """,
    ),
    Check(
        "stop arrival delays within plausible bounds",
        """
        SELECT count(*) FROM dwh.fact_ride_stop
        WHERE date_key = %(dk)s
          AND arrival_delay_min IS NOT NULL
          AND arrival_delay_min NOT BETWEEN -30 AND 120
        """,
    ),
    Check(
        "observed ride stops within GPS distance threshold",
        """
        SELECT count(*) FROM dwh.fact_ride_stop
        WHERE date_key = %(dk)s AND is_observed
          AND (actual_arrival IS NULL OR gps_distance_m > 200)
        """,
    ),
]


def run_checks(conn, day: date) -> list[tuple[str, int]]:  # type: ignore[no-untyped-def]
    """Returns (check, violations) for every check; logs each result."""
    results = []
    with conn.cursor() as cur:
        for check in CHECKS:
            cur.execute(check.sql, {"dk": date_key(day)})
            violations = int(cur.fetchone()[0])
            log.log(logging.ERROR if violations else logging.INFO,
                    "[%s] %s: %d violation(s)", "FAIL" if violations else "OK", check.name,
                    violations)  # fmt: skip
            results.append((check.name, violations))
    return results
