"""OpenBus SIRI vehicle locations -> enriched events -> Kafka `transit.buses`.

One run = one pull of the last ~15 minutes (ending 5 minutes ago, because OpenBus
ingests with a delay), then exit.
"""

from __future__ import annotations

import json
import logging
from datetime import datetime, timedelta, timezone
from typing import Any

import requests

from common import config
from common.infra import DeliveryReport, http_session, make_producer, setup_logging

log = logging.getLogger("bus_producer")

SIRI_URL = "https://open-bus-stride-api.hasadna.org.il/siri_vehicle_locations/list"
GTFS_ROUTES_URL = "https://open-bus-stride-api.hasadna.org.il/gtfs_routes/list"

OPERATOR_NAMES = {
    3: "אגד", 4: "אגד תעבורה", 5: "דן", 7: "נסיעות ותיירות",
    14: "נתיב אקספרס", 15: "מטרופולין", 16: "סופרבוס",
    18: "קווים", 25: "אלקטרה אפיקים", 31: "דן בדרום", 32: "דן באר שבע",
}  # fmt: skip

CONGESTED_BELOW_KMH = 15


def lookup_route_details(session: requests.Session, line_refs: set[int]) -> dict[int, dict]:
    """line_ref -> {line_number, route_name} from the latest GTFS route of each line."""
    route_cache: dict[int, dict] = {}
    log.info("Looking up route details for %d unique lines", len(line_refs))
    for line_ref in line_refs:
        try:
            resp = session.get(
                GTFS_ROUTES_URL,
                params={"line_refs": line_ref, "order_by": "date desc", "limit": 1},
                timeout=8,
            )
            routes = resp.json() if resp.ok else []
        except (requests.RequestException, ValueError) as exc:
            log.warning("GTFS lookup failed for line %s: %s", line_ref, exc)
            continue
        if routes:
            route = routes[0]
            route_cache[line_ref] = {
                "line_number": route.get("route_short_name") or str(line_ref),
                "route_name": route.get("route_long_name") or "N/A",
            }
    return route_cache


def classify_speed(velocity: float | None) -> str:
    if not velocity or velocity <= 0:
        return "STOPPED"
    if velocity < CONGESTED_BELOW_KMH:
        return "CONGESTED"
    return "FLOWING"


def build_bus_event(bus: dict[str, Any], route_lookup: dict[int, dict]) -> dict[str, Any] | None:
    """Raw SIRI record -> event for Kafka, or None when it cannot be placed on a map."""
    lat, lon = bus.get("lat"), bus.get("lon")
    if lat is None or lon is None:
        return None

    op_id = bus.get("siri_route__operator_ref")
    line_ref = bus.get("siri_route__line_ref")
    route_info = route_lookup.get(line_ref) or {"line_number": str(line_ref), "route_name": "N/A"}
    velocity = bus.get("velocity")

    return {
        "event_id": str(bus.get("id")),
        "timestamp": bus.get("recorded_at_time"),
        "operator_id": op_id,
        "operator_name": OPERATOR_NAMES.get(op_id, f"Operator_{op_id}"),
        "line_number": route_info["line_number"],
        "route_name": route_info["route_name"],
        "vehicle_id": str(bus.get("siri_ride__vehicle_ref") or bus.get("id")),
        "velocity_kmh": velocity or 0,
        "traffic_status": classify_speed(velocity),
        "location": {"lat": float(lat), "lon": float(lon)},
    }


def run_producer(limit: int = 150) -> None:
    setup_logging()
    session = http_session()
    producer = make_producer()
    report = DeliveryReport(log)

    time_to = datetime.now(timezone.utc) - timedelta(minutes=5)
    time_from = time_to - timedelta(minutes=15)

    resp = session.get(
        SIRI_URL,
        params={
            "recorded_at_time_from": time_from.isoformat(),
            "recorded_at_time_to": time_to.isoformat(),
            "limit": limit,
        },
        timeout=30,
    )
    resp.raise_for_status()
    raw_buses = resp.json()
    log.info("Fetched %d GPS pings from OpenBus", len(raw_buses))

    line_refs = {b["siri_route__line_ref"] for b in raw_buses if b.get("siri_route__line_ref")}
    route_lookup = lookup_route_details(session, line_refs)

    skipped = 0
    for bus in raw_buses:
        event = build_bus_event(bus, route_lookup)
        if event is None:
            skipped += 1
            continue
        producer.produce(
            topic=config.TRANSIT_TOPIC,
            key=event["vehicle_id"].encode("utf-8"),
            value=json.dumps(event, ensure_ascii=False).encode("utf-8"),
            on_delivery=report,
        )
        producer.poll(0)

    producer.flush(30)
    log.info(
        "[OK] Produced %d events to '%s' (skipped without coordinates: %d, failed: %d)",
        report.delivered, config.TRANSIT_TOPIC, skipped, report.failed,
    )  # fmt: skip
    if report.failed:
        raise SystemExit(1)


if __name__ == "__main__":
    run_producer()
