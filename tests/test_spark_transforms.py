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


PLANNED_STOPS_COLS = (
    "id long, service_date string, gtfs_ride_id long, stop_sequence int, arrival_time string, "
    "gtfs_stop__code int, gtfs_stop__name string, gtfs_stop__city string, "
    "gtfs_stop__lat double, gtfs_stop__lon double"
)
ACTUAL_STOPS_COLS = (
    "id long, siri_ride_id long, order int, "
    "nearest_siri_vehicle_location__recorded_at_time string, "
    "nearest_siri_vehicle_location__distance_from_siri_ride_stop_meters double"
)


@pytest.fixture
def ride_stops(spark, rides):
    planned_stops = spark.createDataFrame(
        [
            # ride 1 (siri 100): valid on-time observation (+3 min) with duplicate GPS
            (
                1001,
                "2026-12-15",
                1,
                1,
                "2026-12-15T06:00:00+00:00",
                1000,
                "Central Station",
                "Tel Aviv",
                32.055,
                34.780,
            ),
            # ride 2 (siri 102): valid late observation (+10 min)
            (
                1002,
                "2026-12-15",
                2,
                1,
                "2026-12-15T08:00:00+00:00",
                1000,
                "Central Station",
                "Tel Aviv",
                32.055,
                34.780,
            ),
            # ride 3 (siri 105): extreme delay (+150 min) -> flagged as delay_outlier
            (
                1003,
                "2026-12-15",
                3,
                1,
                "2026-12-15T10:00:00+00:00",
                1000,
                "Central Station",
                "Tel Aviv",
                32.055,
                34.780,
            ),
            # ride 5 (missed): not observed; null stop_name verifies dim_stop prefers non-null
            (
                1004,
                "2026-12-15",
                5,
                1,
                "2026-12-15T12:00:00+00:00",
                1000,
                None,
                None,
                32.055,
                34.780,
            ),
            # ride 4 (siri 103, line 20): GPS point > 200m away -> ignored; null stop_name
            (
                1005,
                "2026-12-15",
                4,
                2,
                "2026-12-15T22:45:00+00:00",
                2000,
                None,
                None,
                32.100,
                34.800,
            ),
            # ride 999 (not in silver_rides): dropped by inner join
            (
                1006,
                "2026-12-15",
                999,
                1,
                "2026-12-15T06:00:00+00:00",
                1000,
                "Central Station",
                "Tel Aviv",
                32.055,
                34.780,
            ),
        ],
        PLANNED_STOPS_COLS,
    )
    actual_stops = spark.createDataFrame(
        [
            # duplicate for (100, 1): closer GPS point (35m) must win over 120m
            (5001, 100, 1, "2026-12-15T06:02:00+00:00", 120.0),
            (5002, 100, 1, "2026-12-15T06:03:00+00:00", 35.0),
            (5003, 102, 1, "2026-12-15T08:10:00+00:00", 50.0),
            (5004, 105, 1, "2026-12-15T12:30:00+00:00", 40.0),
            (5005, 103, 2, "2026-12-15T22:50:00+00:00", 250.0),  # > 200m: dropped
        ],
        ACTUAL_STOPS_COLS,
    )
    return tf.silver_ride_stops(planned_stops, actual_stops, rides)


def test_silver_ride_stops_join_distance_and_outliers(ride_stops):
    by_id = {r.gtfs_ride_stop_id: r for r in ride_stops.collect()}
    assert sorted(by_id) == [1001, 1002, 1003, 1004, 1005]

    assert by_id[1001].is_observed and by_id[1001].gps_distance_m == 35.0
    assert by_id[1001].arrival_delay_min == 3.0 and not by_id[1001].delay_outlier
    assert by_id[1001].planned_arrival_hour == 8  # 06:00 UTC = 08:00 Israel winter

    assert by_id[1002].arrival_delay_min == 10.0

    assert by_id[1003].is_observed and by_id[1003].delay_outlier
    assert by_id[1003].arrival_delay_min is None

    assert not by_id[1004].is_observed and by_id[1004].actual_arrival is None

    assert not by_id[1005].is_observed and by_id[1005].actual_arrival is None
    assert by_id[1005].planned_arrival_hour == 0  # 22:45 UTC = 00:45 next day


def test_dim_stop_and_fact_ride_stop(ride_stops):
    stops = {r.stop_key: r for r in tf.dim_stop(ride_stops).collect()}
    assert stops[1000].stop_name == "Central Station"
    assert stops[1000].city == "Tel Aviv"
    assert stops[2000].stop_name == "Stop 2000" and stops[2000].city is None

    row = next(r for r in tf.fact_ride_stop(ride_stops).collect() if r.gtfs_ride_stop_id == 1001)
    assert (row.date_key, row.line_key, row.operator_key, row.stop_key) == (20261215, 10, 5, 1000)


def test_agg_stop_daily_kpis(ride_stops):
    by_key = {(r.line_key, r.stop_key): r for r in tf.agg_stop_daily(ride_stops).collect()}

    s1000 = by_key[(10, 1000)]
    assert (s1000.planned_stops, s1000.observed_stops, s1000.valid_delay_stops) == (4, 3, 2)
    assert s1000.avg_delay_min == 6.5  # outlier excluded
    assert s1000.p90_delay_min == 10.0
    assert (s1000.on_time_pct, s1000.late_5m_pct) == (50.0, 50.0)
    assert s1000.date_key == 20261215

    s2000 = by_key[(20, 2000)]
    assert (s2000.planned_stops, s2000.observed_stops, s2000.valid_delay_stops) == (1, 0, 0)
    assert s2000.avg_delay_min is None and s2000.on_time_pct is None


def test_silver_rides_duplicates_pick_closest_start_not_longest(spark):
    planned = spark.createDataFrame(
        [(1, "2026-12-15", 10, 5, "2026-12-15T06:00:00+00:00", "2026-12-15T07:00:00+00:00")],
        PLANNED_COLS,
    )
    actual = spark.createDataFrame(
        [
            (301, 1, "bus-a", 65.0, "2026-12-15T06:00:00+00:00"),  # the planned departure
            (302, 1, "bus-b", 160.0, "2026-12-15T07:30:00+00:00"),  # longer, but a later trip
            (303, 1, "bus-c", None, "2026-12-15T06:00:00+00:00"),  # no duration: last resort
        ],
        ACTUAL_COLS + ", scheduled_start_time string",
    )
    (ride,) = tf.silver_rides(planned, actual).collect()
    assert ride.siri_ride_id == 301 and ride.duration_delta_min == 5.0


def test_silver_rides_falls_back_to_route_gtfs_ride_id(spark):
    planned = spark.createDataFrame(
        [
            (1, "2026-12-13", 10, 5, "2026-12-13T06:00:00+00:00", "2026-12-13T07:00:00+00:00"),
            (2, "2026-12-13", 10, 5, "2026-12-13T08:00:00+00:00", "2026-12-13T09:00:00+00:00"),
            (3, "2026-12-13", 10, 5, "2026-12-13T10:00:00+00:00", "2026-12-13T11:00:00+00:00"),
            (4, "2026-12-13", 10, 5, "2026-12-13T12:00:00+00:00", "2026-12-13T13:00:00+00:00"),
            (5, "2026-12-13", 10, 5, "2026-12-13T14:00:00+00:00", "2026-12-13T15:00:00+00:00"),
        ],
        PLANNED_COLS,
    )
    actual = spark.createDataFrame(
        [
            (201, 9999, 1, "bus-a", 65.0),  # Primary ID belongs to another service day.
            (202, 2, 1, "bus-b", 58.0),  # Today's primary ID takes precedence.
            (203, None, 3, "bus-c", 60.0),
            (204, 4, 5, "bus-d", 62.0),  # Must not also mark ride 5 as executed.
        ],
        "id long, gtfs_ride_id long, route_gtfs_ride_id long, "
        "vehicle_ref string, duration_minutes double",
    )
    by_id = {r.gtfs_ride_id: r for r in tf.silver_rides(planned, actual).collect()}
    assert by_id[1].siri_ride_id == 201 and by_id[1].duration_delta_min == 5.0
    assert by_id[2].siri_ride_id == 202 and by_id[2].duration_delta_min == -2.0
    assert by_id[3].siri_ride_id == 203
    assert by_id[4].siri_ride_id == 204
    assert not by_id[5].is_executed and by_id[5].siri_ride_id is None
