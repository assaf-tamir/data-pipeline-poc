"""Spark transformation tests on a local SparkSession (marker `spark`).

Run with:  uv sync --group spark && uv run pytest -m spark
Skipped automatically when pyspark or a JVM is not available.
"""

import json
import os
import shutil
import sys
from datetime import datetime

import pytest

pyspark = pytest.importorskip("pyspark")
if not (shutil.which("java") or os.environ.get("JAVA_HOME")):
    pytest.skip("no JVM on PATH", allow_module_level=True)
if sys.platform == "win32":
    # PySpark 3.5 workers are unreliable on Windows; run these in the cluster image instead:
    #   scripts/test_spark.sh
    pytest.skip(
        "Spark tests run on Linux (CI) or via scripts/test_spark.sh", allow_module_level=True
    )

from pyspark.sql import SparkSession  # noqa: E402

from spark_jobs import transforms as tf  # noqa: E402

pytestmark = pytest.mark.spark


@pytest.fixture(scope="module")
def spark():
    # Python workers must use this interpreter; on Windows a bare `python` may be the
    # Microsoft Store stub, which makes every task time out.
    os.environ["PYSPARK_PYTHON"] = sys.executable
    os.environ["PYSPARK_DRIVER_PYTHON"] = sys.executable
    session = (
        SparkSession.builder.master("local[1]")
        .appName("transforms-tests")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", "1")
        .config("spark.ui.enabled", "false")
        .getOrCreate()
    )
    yield session
    session.stop()


PLANNED_COLS = "id long, service_date string, gtfs_route__line_ref int, gtfs_route__operator_ref int, start_time string, end_time string"
ACTUAL_COLS = "id long, gtfs_ride_id long, vehicle_ref string, duration_minutes double"
PINGS_COLS = "event_id string, timestamp string, service_date string, line_ref int, operator_id int, vehicle_id string, velocity_kmh double, traffic_status string, lat double, lon double"
ROUTES_COLS = "id long, date string, line_ref int, operator_ref int, agency_name string, route_short_name string, route_long_name string, route_mkt string, route_direction string"


@pytest.fixture
def rides(spark):
    planned = spark.createDataFrame(
        [
            # line 10: three planned rides, one missed (ride 5)
            (5, "2026-12-15", 10, 5, "2026-12-15T12:00:00+00:00", "2026-12-15T13:00:00+00:00"),
            (1, "2026-12-15", 10, 5, "2026-12-15T06:00:00+00:00", "2026-12-15T07:00:00+00:00"),
            (2, "2026-12-15", 10, 5, "2026-12-15T08:00:00+00:00", "2026-12-15T09:00:00+00:00"),
            (3, "2026-12-15", 10, 5, "2026-12-15T10:00:00+00:00", "2026-12-15T11:00:00+00:00"),
            (3, "2026-12-15", 10, 5, "2026-12-15T10:00:00+00:00", "2026-12-15T11:00:00+00:00"),
            # line 20 (unknown to GTFS routes): one ride, executed
            (4, "2026-12-15", 20, 99, "2026-12-15T22:30:00+00:00", "2026-12-15T23:00:00+00:00"),
        ],
        PLANNED_COLS,
    )
    actual = spark.createDataFrame(
        [
            (100, 1, "bus-a", 70.0),  # 10 minutes slower than planned
            (101, 2, "bus-b", None),  # re-sent journey without duration...
            (102, 2, "bus-b", 55.0),  # ...the complete one wins
            (103, 4, "bus-c", 30.0),
            (105, 3, "bus-e", 700.0),  # SIRI artefact: 700 min for a 60 min ride
            (104, None, "bus-d", 40.0),  # SIRI ride not linked to the plan: ignored
        ],
        ACTUAL_COLS,
    )
    return tf.silver_rides(planned, actual)


def test_silver_rides_grain_is_one_planned_ride(rides):
    by_id = {r.gtfs_ride_id: r for r in rides.collect()}
    assert sorted(by_id) == [1, 2, 3, 4, 5]
    assert not by_id[5].is_executed and by_id[5].siri_ride_id is None
    assert by_id[1].is_executed and by_id[1].duration_delta_min == 10.0
    assert by_id[2].siri_ride_id == 102 and by_id[2].duration_delta_min == -5.0
    assert by_id[3].is_executed and by_id[3].duration_outlier
    assert by_id[3].actual_duration_min is None and by_id[3].duration_delta_min is None
    assert not by_id[1].duration_outlier
    assert by_id[1].planned_duration_min == 60.0


def test_silver_rides_local_start_hour(rides):
    by_id = {r.gtfs_ride_id: r for r in rides.collect()}
    assert by_id[1].planned_start_hour == 8  # 06:00 UTC = 08:00 in Israel (winter)
    assert by_id[4].planned_start_hour == 0  # 22:30 UTC = 00:30 next day


def test_agg_line_daily_ride_and_gps_kpis(spark, rides):
    pings = tf.silver_pings(
        spark.createDataFrame(
            [
                (
                    "p1",
                    "2026-12-15T06:10:00+00:00",
                    "2026-12-15",
                    10,
                    5,
                    "v",
                    20.0,
                    "FLOWING",
                    32.0,
                    34.8,
                ),
                (
                    "p2",
                    "2026-12-15T06:11:00+00:00",
                    "2026-12-15",
                    10,
                    5,
                    "v",
                    0.0,
                    "STOPPED",
                    32.0,
                    34.8,
                ),
                (
                    "p2",
                    "2026-12-15T06:11:00+00:00",
                    "2026-12-15",
                    10,
                    5,
                    "v",
                    0.0,
                    "STOPPED",
                    32.0,
                    34.8,
                ),
            ],
            PINGS_COLS,
        )
    )
    by_line = {r.line_key: r for r in tf.agg_line_daily(rides, pings).collect()}

    line10 = by_line[10]
    assert (line10.planned_rides, line10.executed_rides, line10.missed_rides) == (4, 3, 1)
    assert line10.missed_pct == 25.0
    assert line10.avg_duration_delta_min == 2.5  # the outlier ride is not averaged
    assert (line10.gps_pings, line10.avg_speed_kmh, line10.stopped_pct) == (2, 10.0, 50.0)
    assert line10.date_key == 20261215

    line20 = by_line[20]
    assert (line20.planned_rides, line20.missed_rides, line20.gps_pings) == (1, 0, 0)
    assert line20.avg_speed_kmh is None


def test_dimensions_get_placeholders_for_members_missing_from_routes(spark, rides):
    routes = spark.createDataFrame(
        [
            (1, "2026-12-14", 10, 5, "Dan", "1", "old name", "m", "1"),
            (2, "2026-12-15", 10, 5, "Dan", "1", "new name", "m", "1"),
        ],
        ROUTES_COLS,
    )
    lines = {r.line_key: r for r in tf.dim_line(routes, rides).collect()}
    assert lines[10].route_name == "new name"
    assert lines[20].line_number == "20" and lines[20].route_name is None

    operators = {r.operator_key: r.operator_name for r in tf.dim_operator(routes, rides).collect()}
    assert operators == {5: "Dan", 99: "Operator 99"}


def test_fact_ride_keys(rides):
    row = next(r for r in tf.fact_ride(rides).collect() if r.gtfs_ride_id == 1)
    assert (row.date_key, row.line_key, row.operator_key) == (20261215, 10, 5)


def test_streaming_parse_and_windows(spark):
    def event(event_id, minute, speed, status, line_ref=7):
        return {
            "event_id": event_id,
            "timestamp": f"2026-12-15T10:{minute:02d}:00+00:00",
            "line_ref": line_ref,
            "line_number": "7",
            "operator_name": "Dan",
            "velocity_kmh": speed,
            "traffic_status": status,
            "location": {"lat": 32.0, "lon": 34.0},
        }

    values = [
        json.dumps(event("a", 1, 30.0, "FLOWING")),
        json.dumps(event("b", 3, 0.0, "STOPPED")),
        json.dumps(event("c", 6, 40.0, "FLOWING")),  # next 5-minute window
        json.dumps(event("d", 1, 10.0, "CONGESTED", line_ref=None)),  # no line: dropped
        "{not json",  # dropped
    ]
    kafka_df = spark.createDataFrame([(v.encode(),) for v in values], "value binary")
    windows = {r.w.start: r for r in tf.line_speed_windows(tf.parse_bus_events(kafka_df)).collect()}
    first = windows[datetime(2026, 12, 15, 10, 0)]
    assert (first.pings, first.avg_speed_kmh, first.stopped_pct) == (2, 15.0, 50.0)
    assert windows[datetime(2026, 12, 15, 10, 5)].pings == 1
