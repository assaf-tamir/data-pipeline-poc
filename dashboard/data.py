"""Read-only data access layer for the transit Streamlit dashboard."""

from __future__ import annotations

import os
from contextlib import closing
from datetime import date
from typing import Any

import psycopg2
import requests
from dotenv import load_dotenv
from psycopg2.extras import RealDictCursor

STATUS_COLORS_RGB: dict[str, list[int]] = {
    "FLOWING": [34, 197, 94, 200],
    "CONGESTED": [249, 115, 22, 200],
    "STOPPED": [239, 68, 68, 200],
}
DEFAULT_COLOR_RGB: list[int] = [148, 163, 184, 180]


def get_pg_config() -> dict[str, Any]:
    """Return PostgreSQL connection settings for the read-only analyst_ro role."""
    load_dotenv()
    return {
        "host": os.getenv("POSTGRES_HOST", "127.0.0.1"),
        "port": int(os.getenv("POSTGRES_PORT", "5434")),
        "dbname": os.getenv("DWH_DB", "transit_dwh"),
        "user": os.getenv("DWH_ANALYST_USER", "analyst_ro"),
        "password": os.getenv("DWH_ANALYST_PASSWORD", "analyst_dev_password"),
    }


def get_es_url() -> str:
    """Return the Elasticsearch base URL."""
    load_dotenv()
    return os.getenv("ES_URL", "http://127.0.0.1:9200").rstrip("/")


def query_rows(sql: str, params: tuple[Any, ...] | None = None) -> list[dict[str, Any]]:
    """Run a read-only SELECT query against PostgreSQL as analyst_ro."""
    cfg = get_pg_config()
    with (
        closing(psycopg2.connect(**cfg)) as conn,
        conn.cursor(cursor_factory=RealDictCursor) as cur,
    ):
        cur.execute(sql, params)
        return [dict(row) for row in cur.fetchall()]


def fetch_available_dates() -> list[date]:
    """Return service dates that already have data in dwh.agg_line_daily."""
    sql = """
        SELECT d.full_date
        FROM dwh.dim_date d
        WHERE EXISTS (
            SELECT 1 FROM dwh.agg_line_daily a WHERE a.date_key = d.date_key
        )
        ORDER BY d.full_date DESC
    """
    return [row["full_date"] for row in query_rows(sql)]


def fetch_daily_kpis(
    service_date: date,
    operator_name: str | None = None,
) -> dict[str, Any]:
    """Return top-level daily KPIs, optionally filtered by operator."""
    sql = """
        SELECT
            COALESCE(SUM(a.planned_rides), 0) AS planned_rides,
            COALESCE(SUM(a.executed_rides), 0) AS executed_rides,
            COALESCE(SUM(a.missed_rides), 0) AS missed_rides,
            ROUND(
                100.0 * COALESCE(SUM(a.missed_rides), 0)
                / NULLIF(SUM(a.planned_rides), 0),
                2
            ) AS missed_pct,
            ROUND(AVG(a.avg_duration_delta_min), 1) AS avg_duration_delta_min,
            COUNT(DISTINCT a.line_key) AS analyzed_lines
        FROM dwh.agg_line_daily a
        JOIN dwh.dim_date d USING (date_key)
        JOIN dwh.dim_operator o USING (operator_key)
        WHERE d.full_date = %s
          AND (%s IS NULL OR o.operator_name = %s)
    """
    rows = query_rows(sql, (service_date, operator_name, operator_name))
    return rows[0] if rows else {}


def fetch_operator_ranking(service_date: date) -> list[dict[str, Any]]:
    """Fetch operator performance for a service date from dwh.v_operator_daily."""
    sql = """
        SELECT
            operator_name,
            planned_rides,
            missed_rides,
            missed_pct,
            avg_duration_delta_min
        FROM dwh.v_operator_daily
        WHERE full_date = %s
        ORDER BY missed_pct DESC, planned_rides DESC
    """
    return query_rows(sql, (service_date,))


def fetch_worst_lines(
    service_date: date,
    operator_name: str | None = None,
    limit: int = 15,
) -> list[dict[str, Any]]:
    """Fetch worst-performing lines (>= 5 planned rides) from dwh.v_worst_lines."""
    sql = """
        SELECT
            operator_name,
            line_number,
            route_name,
            planned_rides,
            missed_rides,
            missed_pct,
            avg_duration_delta_min,
            avg_speed_kmh
        FROM dwh.v_worst_lines
        WHERE full_date = %s
          AND (%s IS NULL OR operator_name = %s)
        ORDER BY missed_pct DESC, missed_rides DESC
        LIMIT %s
    """
    return query_rows(sql, (service_date, operator_name, operator_name, limit))


def fetch_hourly_breakdown(
    service_date: date,
    operator_name: str | None = None,
) -> list[dict[str, Any]]:
    """Aggregate planned/missed rides and duration delta by local start hour."""
    sql = """
        SELECT
            f.planned_start_hour AS hour,
            COUNT(*) AS planned_rides,
            SUM(CASE WHEN NOT f.is_executed THEN 1 ELSE 0 END) AS missed_rides,
            ROUND(
                100.0 * SUM(CASE WHEN NOT f.is_executed THEN 1 ELSE 0 END)
                / NULLIF(COUNT(*), 0),
                2
            ) AS missed_pct,
            ROUND(
                AVG(f.duration_delta_min) FILTER (
                    WHERE f.is_executed AND NOT f.duration_outlier
                ),
                1
            ) AS avg_duration_delta_min
        FROM dwh.fact_ride f
        JOIN dwh.dim_date d USING (date_key)
        JOIN dwh.dim_operator o USING (operator_key)
        WHERE d.full_date = %s
          AND (%s IS NULL OR o.operator_name = %s)
        GROUP BY f.planned_start_hour
        ORDER BY f.planned_start_hour
    """
    return query_rows(sql, (service_date, operator_name, operator_name))


def status_to_rgb(status: str | None) -> list[int]:
    """Map traffic_status to an RGBA color for PyDeck rendering."""
    if not status:
        return DEFAULT_COLOR_RGB
    return STATUS_COLORS_RGB.get(status.upper(), DEFAULT_COLOR_RGB)


def deduplicate_latest_buses(hits: list[dict[str, Any]]) -> list[dict[str, Any]]:
    """Keep the newest valid GPS point per vehicle_id and flatten coordinates."""
    seen: set[str] = set()
    cleaned: list[dict[str, Any]] = []

    for doc in hits:
        loc = doc.get("location") or {}
        lat = loc.get("lat")
        lon = loc.get("lon")
        if lat is None or lon is None:
            continue

        vehicle_id = str(doc.get("vehicle_id") or doc.get("event_id") or "")
        if vehicle_id and vehicle_id in seen:
            continue
        if vehicle_id:
            seen.add(vehicle_id)

        status = doc.get("traffic_status") or "UNKNOWN"
        cleaned.append(
            {
                "vehicle_id": vehicle_id,
                "operator_name": doc.get("operator_name") or "Unknown",
                "line_number": str(doc.get("line_number") or ""),
                "route_name": doc.get("route_name") or "",
                "velocity_kmh": doc.get("velocity_kmh") or 0,
                "traffic_status": status,
                "timestamp": doc.get("timestamp") or "",
                "lat": float(lat),
                "lon": float(lon),
                "color": status_to_rgb(status),
            }
        )
    return cleaned


def fetch_live_buses(
    limit: int = 500,
    operator_name: str | None = None,
    es_url: str | None = None,
) -> list[dict[str, Any]]:
    """Fetch recent bus GPS pings from Elasticsearch (poc-transit-buses)."""
    base_url = (es_url or get_es_url()).rstrip("/")
    query: dict[str, Any] = (
        {"term": {"operator_name": operator_name}} if operator_name else {"match_all": {}}
    )
    body = {
        "size": limit,
        "sort": [{"timestamp": {"order": "desc"}}],
        "query": query,
    }
    try:
        resp = requests.post(f"{base_url}/poc-transit-buses/_search", json=body, timeout=5)
        if resp.status_code == 404:
            return []
        resp.raise_for_status()
    except requests.RequestException:
        return []

    hits = [hit.get("_source", {}) for hit in resp.json().get("hits", {}).get("hits", [])]
    return deduplicate_latest_buses(hits)


def fetch_live_line_speeds(
    limit: int = 50,
    es_url: str | None = None,
) -> list[dict[str, Any]]:
    """Fetch recent 5-minute Spark Streaming line metrics from Elasticsearch."""
    base_url = (es_url or get_es_url()).rstrip("/")
    body = {"size": limit, "query": {"match_all": {}}}
    try:
        resp = requests.post(
            f"{base_url}/poc-transit-line-speed/_search",
            json=body,
            timeout=5,
        )
        if resp.status_code == 404:
            return []
        resp.raise_for_status()
    except requests.RequestException:
        return []

    docs = [hit.get("_source", {}) for hit in resp.json().get("hits", {}).get("hits", [])]
    if docs and "window_end" in docs[0]:
        docs.sort(key=lambda d: str(d.get("window_end", "")), reverse=True)
    return docs


DELAY_COLORS_RGB: dict[str, list[int]] = {
    "ON_TIME": [34, 197, 94],  # <= 5 min
    "MODERATE": [245, 158, 11],  # 5 - 15 min
    "SEVERE": [239, 68, 68],  # > 15 min
}


def delay_to_rgb(avg_delay_min: float | None) -> list[int]:
    """Map average stop arrival delay (minutes) to an RGB color for PyDeck."""
    if avg_delay_min is None:
        return DEFAULT_COLOR_RGB
    delay = float(avg_delay_min)
    if delay <= 5.0:
        return DELAY_COLORS_RGB["ON_TIME"]
    if delay <= 15.0:
        return DELAY_COLORS_RGB["MODERATE"]
    return DELAY_COLORS_RGB["SEVERE"]


def prepare_stop_map_rows(rows: list[dict[str, Any]]) -> list[dict[str, Any]]:
    """Convert stop-delay query rows (with Postgres Decimals) into PyDeck-ready records."""
    prepared: list[dict[str, Any]] = []
    for row in rows:
        lat = row.get("lat")
        lon = row.get("lon")
        if lat is None or lon is None:
            continue
        avg_raw = row.get("avg_delay_min")
        p90_raw = row.get("p90_delay_min")
        otp_raw = row.get("on_time_pct")
        avg_delay = float(avg_raw) if avg_raw is not None else None
        p90_delay = float(p90_raw) if p90_raw is not None else None
        on_time = float(otp_raw) if otp_raw is not None else None
        delay_for_radius = max(avg_delay or 0.0, 0.0)
        prepared.append(
            {
                "operator_name": row.get("operator_name") or "",
                "line_number": str(row.get("line_number") or ""),
                "stop_code": row.get("stop_code"),
                "stop_name": row.get("stop_name") or "",
                "city": row.get("city") or "",
                "lat": float(lat),
                "lon": float(lon),
                "valid_delay_stops": int(row.get("valid_delay_stops") or 0),
                "avg_delay_min": round(avg_delay, 1) if avg_delay is not None else None,
                "p90_delay_min": round(p90_delay, 1) if p90_delay is not None else None,
                "on_time_pct": round(on_time, 1) if on_time is not None else None,
                "color": delay_to_rgb(avg_delay),
                "radius": int(min(500, max(120, 120 + delay_for_radius * 8))),
            }
        )
    return prepared


def fetch_stop_delays(
    service_date: date,
    operator_name: str | None = None,
    limit: int = 300,
) -> list[dict[str, Any]]:
    """Return stop-level arrival delay aggregates from dwh.v_stop_delays."""
    sql = """
        SELECT operator_name,
               line_number,
               route_name,
               stop_code,
               stop_name,
               city,
               lat,
               lon,
               planned_stops,
               observed_stops,
               valid_delay_stops,
               avg_delay_min,
               p90_delay_min,
               on_time_pct,
               late_5m_pct
        FROM dwh.v_stop_delays
        WHERE full_date = %s
          AND (%s IS NULL OR operator_name = %s)
        ORDER BY avg_delay_min DESC NULLS LAST, valid_delay_stops DESC
        LIMIT %s
    """
    return query_rows(sql, (service_date, operator_name, operator_name, limit))
