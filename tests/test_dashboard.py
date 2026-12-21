"""Unit tests for the Streamlit dashboard read-only data layer."""

from __future__ import annotations

from datetime import date
from decimal import Decimal
from typing import Any

import pytest
import requests

from dashboard import data


class _FakeResponse:
    def __init__(self, status_code: int, payload: dict[str, Any] | None = None) -> None:
        self.status_code = status_code
        self._payload = payload or {}

    def raise_for_status(self) -> None:
        if self.status_code >= 400:
            raise requests.HTTPError(f"HTTP {self.status_code}")

    def json(self) -> dict[str, Any]:
        return self._payload


def test_get_pg_config_defaults_and_overrides(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(data, "load_dotenv", lambda: None)
    for var in (
        "POSTGRES_HOST",
        "POSTGRES_PORT",
        "DWH_DB",
        "DWH_ANALYST_USER",
        "DWH_ANALYST_PASSWORD",
    ):
        monkeypatch.delenv(var, raising=False)

    default_cfg = data.get_pg_config()
    assert default_cfg["host"] == "127.0.0.1"
    assert default_cfg["port"] == 5434
    assert default_cfg["dbname"] == "transit_dwh"
    assert default_cfg["user"] == "analyst_ro"

    monkeypatch.setenv("POSTGRES_HOST", "postgres")
    monkeypatch.setenv("POSTGRES_PORT", "5432")
    monkeypatch.setenv("DWH_ANALYST_PASSWORD", "custom_ro_pass")

    override_cfg = data.get_pg_config()
    assert override_cfg["host"] == "postgres"
    assert override_cfg["port"] == 5432
    assert override_cfg["password"] == "custom_ro_pass"


def test_status_to_rgb() -> None:
    assert data.status_to_rgb("FLOWING") == data.STATUS_COLORS_RGB["FLOWING"]
    assert data.status_to_rgb("congested") == data.STATUS_COLORS_RGB["CONGESTED"]
    assert data.status_to_rgb("STOPPED") == data.STATUS_COLORS_RGB["STOPPED"]
    assert data.status_to_rgb(None) == data.DEFAULT_COLOR_RGB
    assert data.status_to_rgb("UNKNOWN") == data.DEFAULT_COLOR_RGB


def test_deduplicate_latest_buses() -> None:
    hits = [
        {
            "vehicle_id": "v1",
            "operator_name": "דן",
            "line_number": "63",
            "velocity_kmh": 35,
            "traffic_status": "FLOWING",
            "timestamp": "2026-12-20T12:05:00Z",
            "location": {"lat": 32.08, "lon": 34.78},
        },
        {
            # Older duplicate for v1 - should be skipped
            "vehicle_id": "v1",
            "operator_name": "דן",
            "line_number": "63",
            "velocity_kmh": 0,
            "traffic_status": "STOPPED",
            "timestamp": "2026-12-20T12:00:00Z",
            "location": {"lat": 32.07, "lon": 34.77},
        },
        {
            # Missing coordinates - should be dropped
            "vehicle_id": "v2",
            "operator_name": "קווים",
            "location": {},
        },
        {
            "vehicle_id": "v3",
            "operator_name": "סופרבוס",
            "line_number": "58",
            "velocity_kmh": 10,
            "traffic_status": "CONGESTED",
            "timestamp": "2026-12-20T12:04:00Z",
            "location": {"lat": 32.81, "lon": 34.99},
        },
    ]

    result = data.deduplicate_latest_buses(hits)
    assert [row["vehicle_id"] for row in result] == ["v1", "v3"]
    assert result[0]["velocity_kmh"] == 35
    assert result[0]["lat"] == 32.08
    assert result[0]["color"] == data.STATUS_COLORS_RGB["FLOWING"]
    assert result[1]["color"] == data.STATUS_COLORS_RGB["CONGESTED"]


def test_fetch_daily_kpis_empty_and_populated(monkeypatch: pytest.MonkeyPatch) -> None:
    captured: dict[str, Any] = {}

    def fake_query(sql: str, params: tuple[Any, ...] | None = None) -> list[dict[str, Any]]:
        captured["sql"] = sql
        captured["params"] = params
        return [{"planned_rides": 100, "executed_rides": 95, "missed_rides": 5, "missed_pct": 5.0}]

    monkeypatch.setattr(data, "query_rows", fake_query)
    day = date(2026, 12, 15)
    res = data.fetch_daily_kpis(day, "דן")

    assert res["missed_rides"] == 5
    assert captured["params"] == (day, "דן", "דן")
    # Same ride-weighted formula as the daily trends, so both tabs show the same number.
    assert data.WEIGHTED_DURATION_DELTA_SQL in captured["sql"]
    assert "AVG(a.avg_duration_delta_min)" not in captured["sql"]

    monkeypatch.setattr(data, "query_rows", lambda _sql, _params=None: [])
    assert data.fetch_daily_kpis(day) == {}


def test_fetch_live_buses_filters_and_handles_errors(monkeypatch: pytest.MonkeyPatch) -> None:
    sent_bodies: list[dict[str, Any]] = []

    def fake_post(url: str, json: dict[str, Any], timeout: int) -> _FakeResponse:
        assert url == "http://es:9200/poc-transit-buses/_search"
        assert timeout == 5
        sent_bodies.append(json)
        return _FakeResponse(
            200,
            {
                "hits": {
                    "hits": [
                        {
                            "_source": {
                                "vehicle_id": "v9",
                                "operator_name": "קווים",
                                "line_number": "20",
                                "traffic_status": "STOPPED",
                                "location": {"lat": 32.1, "lon": 34.8},
                            }
                        }
                    ]
                }
            },
        )

    monkeypatch.setattr(data.requests, "post", fake_post)
    rows = data.fetch_live_buses(limit=100, operator_name="קווים", es_url="http://es:9200/")
    assert len(rows) == 1
    assert sent_bodies[0]["query"] == {"term": {"operator_name": "קווים"}}

    monkeypatch.setattr(data.requests, "post", lambda *_a, **_kw: _FakeResponse(404))
    assert data.fetch_live_buses(es_url="http://es:9200") == []

    def raise_conn_error(*_a: Any, **_kw: Any) -> Any:
        raise requests.ConnectionError("ES unreachable")

    monkeypatch.setattr(data.requests, "post", raise_conn_error)
    assert data.fetch_live_buses(es_url="http://es:9200") == []


def test_line_location_url() -> None:
    assert data.line_location_url({"lat": 32.082250833, "lon": 34.835709}) == (
        "https://www.google.com/maps/search/?api=1&query=32.08225,34.83571"
    )
    for location in (None, {}, {"lat": 32}, {"lat": None, "lon": 35}, {"lat": 32, "lon": 181}):
        assert data.line_location_url(location) is None


def test_fetch_live_line_speeds_sorts_desc(monkeypatch: pytest.MonkeyPatch) -> None:
    def fake_post(url: str, json: dict[str, Any], timeout: int) -> _FakeResponse:
        assert url == "http://es:9200/poc-transit-line-speed/_search"
        assert json["size"] == 1
        # Sorting a capped result locally cannot recover a newer window outside that page.
        assert json["sort"] == [{"window_end": {"order": "desc"}}]
        latest = {"line_number": "2", "window_end": "2026-12-21T12:15:00Z"}
        return _FakeResponse(200, {"hits": {"hits": [{"_source": latest}]}})

    monkeypatch.setattr(data.requests, "post", fake_post)
    rows = data.fetch_live_line_speeds(limit=1, es_url="http://es:9200")
    assert [r["line_number"] for r in rows] == ["2"]


def test_delay_to_rgb() -> None:
    assert data.delay_to_rgb(None) == data.DEFAULT_COLOR_RGB
    assert data.delay_to_rgb(-1.5) == data.DELAY_COLORS_RGB["ON_TIME"]
    assert data.delay_to_rgb(5.0) == data.DELAY_COLORS_RGB["ON_TIME"]
    assert data.delay_to_rgb(10.2) == data.DELAY_COLORS_RGB["MODERATE"]
    assert data.delay_to_rgb(28.4) == data.DELAY_COLORS_RGB["SEVERE"]


def test_prepare_stop_map_rows() -> None:
    rows = [
        {
            "operator_name": "סופרבוס",
            "line_number": "143",
            "stop_code": 31424,
            "stop_name": "רכבת קריית אריה",
            "city": "פתח תקווה",
            "lat": Decimal("32.104500"),
            "lon": Decimal("34.863200"),
            "valid_delay_stops": 8,
            "avg_delay_min": Decimal("51.7"),
            "p90_delay_min": Decimal("75.4"),
            "on_time_pct": Decimal("0.00"),
        },
        {
            "operator_name": "דן",
            "line_number": "63",
            "stop_code": 99999,
            "stop_name": "Missing coords",
            "lat": None,
            "lon": Decimal("34.780000"),
            "avg_delay_min": Decimal("2.0"),
        },
    ]

    prepared = data.prepare_stop_map_rows(rows)
    assert len(prepared) == 1
    first = prepared[0]
    assert first["lat"] == 32.1045 and first["lon"] == 34.8632
    assert first["avg_delay_min"] == 51.7
    assert first["color"] == data.DELAY_COLORS_RGB["SEVERE"]
    assert first["radius"] == 500


def test_fetch_stop_delays(monkeypatch: pytest.MonkeyPatch) -> None:
    captured: dict[str, Any] = {}

    def fake_query(sql: str, params: tuple[Any, ...] | None = None) -> list[dict[str, Any]]:
        captured["sql"] = sql
        captured["params"] = params
        return [{"stop_code": 31424, "avg_delay_min": Decimal("51.7")}]

    monkeypatch.setattr(data, "query_rows", fake_query)
    day = date(2026, 12, 15)
    rows = data.fetch_stop_delays(day, "סופרבוס", limit=50)

    assert len(rows) == 1
    assert "dwh.v_stop_delays" in captured["sql"]
    assert captured["params"] == (day, "סופרבוס", "סופרבוס", 50)


def test_fetch_daily_trends(monkeypatch: pytest.MonkeyPatch) -> None:
    captured: dict[str, Any] = {}

    def fake_query(sql: str, params: tuple[Any, ...] | None = None) -> list[dict[str, Any]]:
        captured["sql"] = sql
        captured["params"] = params
        return [
            {
                "full_date": date(2026, 12, 15),
                "planned_rides": 3664,
                "stop_coverage_pct": Decimal("7.3"),
                "avg_stop_delay_min": Decimal("10.2"),
                "stop_on_time_pct": Decimal("40.0"),
            },
            {
                "full_date": date(2026, 12, 20),
                "planned_rides": 4004,
                "stop_coverage_pct": Decimal("1.5"),
                "avg_stop_delay_min": Decimal("-1.7"),
                "stop_on_time_pct": Decimal("60.0"),
            },
        ]

    monkeypatch.setattr(data, "query_rows", fake_query)
    rows = data.fetch_daily_trends("סופרבוס")

    assert len(rows) == 2
    assert "dwh.agg_stop_daily" in captured["sql"]
    assert "analyzed_lines" in captured["sql"]
    complete, incomplete = rows
    assert complete["stop_data_complete"] and complete["avg_stop_delay_min"] == Decimal("10.2")
    # Coverage far below the typical day (still being processed) is left out, not -1.7 min.
    assert not incomplete["stop_data_complete"]
    assert incomplete["avg_stop_delay_min"] is None and incomplete["stop_on_time_pct"] is None
    assert "lines_all_days" in captured["sql"]
    assert captured["params"] == ("סופרבוס",) * 6


def test_summarize_weekday_vs_weekend() -> None:
    rows = [
        {
            "is_weekend": False,
            "planned_rides": 3000,
            "executed_rides": 2850,
            "missed_rides": 150,
            "valid_delay_stops": 100,
            "avg_duration_delta_min": Decimal("14.0"),
            "avg_stop_delay_min": Decimal("12.0"),
        },
        {
            "is_weekend": False,
            "planned_rides": 4000,
            "executed_rides": 3800,
            "missed_rides": 200,
            "valid_delay_stops": 300,
            "avg_duration_delta_min": Decimal("16.0"),
            "avg_stop_delay_min": Decimal("18.0"),
        },
        {
            "is_weekend": False,
            "planned_rides": 0,
            "executed_rides": 0,
            "missed_rides": 0,
            "valid_delay_stops": 0,
            "avg_duration_delta_min": float("nan"),
            "avg_stop_delay_min": float("nan"),
        },
        {
            "is_weekend": True,
            "planned_rides": 1000,
            "executed_rides": 980,
            "missed_rides": 20,
            "valid_delay_stops": 0,
            "avg_duration_delta_min": Decimal("6.0"),
            "avg_stop_delay_min": None,
        },
    ]

    summary = data.summarize_weekday_vs_weekend(rows)
    assert len(summary) == 2

    weekday, weekend = summary
    assert weekday["days"] == 3
    assert weekday["avg_daily_planned"] == 2333
    assert weekday["missed_pct"] == 5.0
    # Weighted by executed rides / valid stop observations, not a mean of daily means.
    assert weekday["avg_duration_delta_min"] == 15.1
    assert weekday["avg_stop_delay_min"] == 16.5

    assert weekend["days"] == 1
    assert weekend["avg_daily_planned"] == 1000
    assert weekend["missed_pct"] == 2.0
    assert weekend["avg_stop_delay_min"] is None

    assert data.summarize_weekday_vs_weekend([]) == []


def test_mask_incomplete_stop_days_is_relative_to_typical_coverage() -> None:
    rows = [{"stop_coverage_pct": c, "avg_stop_delay_min": 5.0} for c in (7.0, 8.0, 9.0, 2.0)]
    rows.append({"stop_coverage_pct": None, "avg_stop_delay_min": None})
    flags = [r["stop_data_complete"] for r in data.mask_incomplete_stop_days(rows)]
    # Median 7.5% -> days under 3.75% are incomplete; low absolute coverage alone is fine.
    assert flags == [True, True, True, False, False]
