import pytest

from poc_transit.bus_producer import build_bus_event, classify_speed

PING = {
    "id": 9001,
    "recorded_at_time": "2026-12-16T10:00:00+00:00",
    "lat": 32.08,
    "lon": 34.78,
    "velocity": 42,
    "siri_route__operator_ref": 14,
    "siri_route__line_ref": 777,
    "siri_ride__vehicle_ref": "1234567",
}


@pytest.mark.parametrize(
    ("velocity", "expected"),
    [(None, "STOPPED"), (0, "STOPPED"), (-3, "STOPPED"), (1, "CONGESTED"), (14.9, "CONGESTED"),
     (15, "FLOWING"), (90, "FLOWING")],
)  # fmt: skip
def test_classify_speed_thresholds(velocity, expected):
    assert classify_speed(velocity) == expected


def test_event_is_enriched_from_route_lookup():
    event = build_bus_event(PING, {777: {"line_number": "96", "route_name": "TLV-JLM"}})
    assert event == {
        "event_id": "9001",
        "timestamp": "2026-12-16T10:00:00+00:00",
        "operator_id": 14,
        "operator_name": "נתיב אקספרס",
        "line_number": "96",
        "route_name": "TLV-JLM",
        "vehicle_id": "1234567",
        "velocity_kmh": 42,
        "traffic_status": "FLOWING",
        "location": {"lat": 32.08, "lon": 34.78},
    }


def test_unknown_line_and_operator_fall_back():
    ping = {**PING, "siri_route__operator_ref": 99, "velocity": None}
    event = build_bus_event(ping, {})
    assert event is not None
    assert event["line_number"] == "777"
    assert event["route_name"] == "N/A"
    assert event["operator_name"] == "Operator_99"
    assert event["velocity_kmh"] == 0
    assert event["traffic_status"] == "STOPPED"


def test_vehicle_id_falls_back_to_record_id():
    event = build_bus_event({**PING, "siri_ride__vehicle_ref": None}, {})
    assert event is not None
    assert event["vehicle_id"] == "9001"


@pytest.mark.parametrize("missing", ["lat", "lon"])
def test_ping_without_coordinates_is_skipped(missing):
    assert build_bus_event({**PING, missing: None}, {}) is None
