"""Pure DataFrame transformations (no I/O), shared by the jobs and the unit tests.

Only built-in Spark SQL functions are used - no Python UDFs - so executors never need
this module on their Python path and the logic runs fully inside the JVM.
"""

from __future__ import annotations

from pyspark.sql import Column, DataFrame, Window
from pyspark.sql import functions as F
from pyspark.sql import types as T

LOCAL_TZ = "Asia/Jerusalem"
STOPPED = "STOPPED"
# SIRI sometimes keeps a journey "open" for hours after the bus finished (seen in real data:
# 600-1400 min for a 50 min ride). A duration above max(3 x planned, planned + 120 min) is
# treated as a reporting artefact: the ride still counts as executed, but its duration is
# not used for delay KPIs.
OUTLIER_FACTOR = 3.0
OUTLIER_EXTRA_MIN = 120.0


def _minutes_between(start: Column, end: Column) -> Column:
    return F.round((F.unix_timestamp(end) - F.unix_timestamp(start)) / 60.0, 1)


def _latest_per_key(df: DataFrame, key: str, order: Column) -> DataFrame:
    w = Window.partitionBy(key).orderBy(order)
    return df.withColumn("_rn", F.row_number().over(w)).where("_rn = 1").drop("_rn")


# ---------------------------------------------------------------- silver


def silver_pings(raw: DataFrame) -> DataFrame:
    """Raw GPS pings -> one typed row per event (replays and overlapping pulls removed)."""
    return (
        raw.select(
            F.col("event_id").cast("string").alias("event_id"),
            F.to_timestamp("timestamp").alias("ts"),
            F.col("service_date").cast("date").alias("service_date"),
            F.col("line_ref").cast("int").alias("line_ref"),
            F.col("operator_id").cast("int").alias("operator_ref"),
            F.col("vehicle_id").cast("string").alias("vehicle_id"),
            F.col("velocity_kmh").cast("double").alias("velocity_kmh"),
            F.col("traffic_status").cast("string").alias("traffic_status"),
            F.col("lat").cast("double").alias("lat"),
            F.col("lon").cast("double").alias("lon"),
        )
        .where(F.col("event_id").isNotNull() & F.col("ts").isNotNull())
        .dropDuplicates(["event_id"])
    )


def silver_rides(planned: DataFrame, actual: DataFrame) -> DataFrame:
    """Planned GTFS rides LEFT JOIN actual SIRI rides on gtfs_ride_id.

    Grain: one planned ride. No match = a missed ride. If several SIRI rides claim the same
    planned ride (re-sent journeys), the one with the most complete duration is kept.
    """
    plan = planned.select(
        F.col("id").cast("long").alias("gtfs_ride_id"),
        F.col("service_date").cast("date").alias("service_date"),
        F.col("gtfs_route__line_ref").cast("int").alias("line_ref"),
        F.col("gtfs_route__operator_ref").cast("int").alias("operator_ref"),
        F.to_timestamp("start_time").alias("planned_start"),
        F.to_timestamp("end_time").alias("planned_end"),
    ).dropDuplicates(["gtfs_ride_id"])

    act = _latest_per_key(
        actual.where(F.col("gtfs_ride_id").isNotNull()).select(
            F.col("gtfs_ride_id").cast("long").alias("gtfs_ride_id"),
            F.col("id").cast("long").alias("siri_ride_id"),
            F.col("vehicle_ref").cast("string").alias("vehicle_ref"),
            F.col("duration_minutes").cast("double").alias("actual_duration_min"),
        ),
        "gtfs_ride_id",
        F.col("actual_duration_min").desc_nulls_last(),
    )

    rides = plan.join(act, "gtfs_ride_id", "left")
    planned_duration = _minutes_between(F.col("planned_start"), F.col("planned_end"))
    limit = F.greatest(planned_duration * OUTLIER_FACTOR, planned_duration + OUTLIER_EXTRA_MIN)
    is_outlier = F.coalesce(F.col("actual_duration_min") > limit, F.lit(False))
    actual_duration = F.when(is_outlier, F.lit(None)).otherwise(F.col("actual_duration_min"))
    return rides.select(
        "gtfs_ride_id",
        "service_date",
        "line_ref",
        "operator_ref",
        "planned_start",
        "planned_end",
        planned_duration.alias("planned_duration_min"),
        F.hour(F.from_utc_timestamp("planned_start", LOCAL_TZ)).alias("planned_start_hour"),
        F.col("siri_ride_id").isNotNull().alias("is_executed"),
        "siri_ride_id",
        "vehicle_ref",
        actual_duration.alias("actual_duration_min"),
        F.round(actual_duration - planned_duration, 1).alias("duration_delta_min"),
        is_outlier.alias("duration_outlier"),
    )


# ---------------------------------------------------------------- gold: dimensions


def dim_operator(routes: DataFrame, rides: DataFrame) -> DataFrame:
    """One row per operator; operators seen only in rides get a placeholder name so every
    fact row has a dimension member (no FK violations, no silently dropped facts)."""
    named = _latest_per_key(
        routes.select(
            F.col("operator_ref").cast("int").alias("operator_key"),
            F.col("agency_name").alias("operator_name"),
            F.col("date").alias("_date"),
        ).where("operator_key IS NOT NULL AND operator_name IS NOT NULL"),
        "operator_key",
        F.col("_date").desc(),
    ).drop("_date")
    unknown = (
        rides.select(F.col("operator_ref").alias("operator_key"))
        .distinct()
        .join(named, "operator_key", "left_anti")
        .withColumn("operator_name", F.concat(F.lit("Operator "), F.col("operator_key")))
    )
    return named.unionByName(unknown)


def dim_line(routes: DataFrame, rides: DataFrame) -> DataFrame:
    named = _latest_per_key(
        routes.select(
            F.col("line_ref").cast("int").alias("line_key"),
            F.col("operator_ref").cast("int").alias("operator_key"),
            F.col("route_short_name").cast("string").alias("line_number"),
            F.col("route_long_name").cast("string").alias("route_name"),
            F.col("route_mkt").cast("string").alias("route_mkt"),
            F.col("route_direction").cast("string").alias("route_direction"),
            F.col("date").alias("_date"),
        ).where("line_key IS NOT NULL"),
        "line_key",
        F.col("_date").desc(),
    ).drop("_date")
    unknown = (
        rides.select(
            F.col("line_ref").alias("line_key"), F.col("operator_ref").alias("operator_key")
        )
        .dropDuplicates(["line_key"])
        .join(named, "line_key", "left_anti")
        .select(
            "line_key",
            "operator_key",
            F.col("line_key").cast("string").alias("line_number"),
            F.lit(None).cast("string").alias("route_name"),
            F.lit(None).cast("string").alias("route_mkt"),
            F.lit(None).cast("string").alias("route_direction"),
        )
    )
    return named.unionByName(unknown)


# ---------------------------------------------------------------- gold: facts


def fact_ride(rides: DataFrame) -> DataFrame:
    return rides.select(
        "gtfs_ride_id",
        F.date_format("service_date", "yyyyMMdd").cast("int").alias("date_key"),
        F.col("line_ref").alias("line_key"),
        F.col("operator_ref").alias("operator_key"),
        "planned_start",
        "planned_end",
        "planned_duration_min",
        "planned_start_hour",
        "is_executed",
        "siri_ride_id",
        "vehicle_ref",
        "actual_duration_min",
        "duration_delta_min",
        "duration_outlier",
    )


def agg_line_daily(rides: DataFrame, pings: DataFrame) -> DataFrame:
    """Grain: line x service date. Ride KPIs from the plan/actual join, speed KPIs from GPS."""
    ride_kpis = rides.groupBy("service_date", "line_ref", "operator_ref").agg(
        F.count("*").cast("int").alias("planned_rides"),
        F.sum(F.col("is_executed").cast("int")).cast("int").alias("executed_rides"),
        F.round(F.avg("duration_delta_min"), 1).alias("avg_duration_delta_min"),
    )
    gps_kpis = (
        pings.where("line_ref IS NOT NULL")
        .groupBy("service_date", "line_ref")
        .agg(
            F.count("*").cast("int").alias("gps_pings"),
            F.round(F.avg("velocity_kmh"), 1).alias("avg_speed_kmh"),
            F.round(100.0 * F.avg((F.col("traffic_status") == STOPPED).cast("int")), 2).alias(
                "stopped_pct"
            ),
        )
    )
    return ride_kpis.join(gps_kpis, ["service_date", "line_ref"], "left").select(
        F.date_format("service_date", "yyyyMMdd").cast("int").alias("date_key"),
        F.col("line_ref").alias("line_key"),
        F.col("operator_ref").alias("operator_key"),
        "planned_rides",
        "executed_rides",
        (F.col("planned_rides") - F.col("executed_rides")).alias("missed_rides"),
        F.round(
            100.0 * (F.col("planned_rides") - F.col("executed_rides")) / F.col("planned_rides"),
            2,
        ).alias("missed_pct"),
        "avg_duration_delta_min",
        F.coalesce("gps_pings", F.lit(0)).alias("gps_pings"),
        "avg_speed_kmh",
        "stopped_pct",
    )


# ---------------------------------------------------------------- streaming

BUS_EVENT_SCHEMA = T.StructType(
    [
        T.StructField("event_id", T.StringType()),
        T.StructField("timestamp", T.StringType()),
        T.StructField("operator_id", T.IntegerType()),
        T.StructField("line_ref", T.IntegerType()),
        T.StructField("operator_name", T.StringType()),
        T.StructField("line_number", T.StringType()),
        T.StructField("route_name", T.StringType()),
        T.StructField("vehicle_id", T.StringType()),
        T.StructField("velocity_kmh", T.DoubleType()),
        T.StructField("traffic_status", T.StringType()),
        T.StructField(
            "location",
            T.StructType(
                [T.StructField("lat", T.DoubleType()), T.StructField("lon", T.DoubleType())]
            ),
        ),
    ]
)


def parse_bus_events(kafka_df: DataFrame) -> DataFrame:
    """Kafka records (binary `value`) -> typed bus events; unparsable records are dropped
    here because the Python sink already routes them to the DLQ."""
    return (
        kafka_df.select(F.from_json(F.col("value").cast("string"), BUS_EVENT_SCHEMA).alias("e"))
        .select("e.*")
        .withColumn("ts", F.to_timestamp("timestamp"))
        .where(F.col("ts").isNotNull() & F.col("line_ref").isNotNull())
    )


def line_speed_windows(events: DataFrame, window: str = "5 minutes") -> DataFrame:
    """Per line and tumbling window: pings, average speed, share of stopped pings and the
    mean position (to place the line on a map)."""
    return events.groupBy(
        F.window("ts", window).alias("w"), "line_ref", "line_number", "operator_name"
    ).agg(
        F.count("*").alias("pings"),
        F.round(F.avg("velocity_kmh"), 1).alias("avg_speed_kmh"),
        F.round(100.0 * F.avg((F.col("traffic_status") == STOPPED).cast("int")), 1).alias(
            "stopped_pct"
        ),
        F.avg("location.lat").alias("lat"),
        F.avg("location.lon").alias("lon"),
    )
