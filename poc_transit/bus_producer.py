"""OpenBus SIRI vehicle locations -> enriched events -> Kafka `transit.buses`.

Each pull reads the last ~15 minutes, ending 5 minutes ago because OpenBus ingests with
a delay. Runs once by default; `--interval N` repeats the pull every N seconds.
"""

from __future__ import annotations

import argparse
import json
import logging
import os
from datetime import datetime, timedelta, timezone
from typing import Any

import requests

from common import config
from common.http import http_session
from common.infra import DeliveryReport, make_producer, run_job, setup_logging

log = logging.getLogger("bus_producer")

SIRI_URL = "https://open-bus-stride-api.hasadna.org.il/siri_vehicle_locations/list"
GTFS_ROUTES_URL = "https://open-bus-stride-api.hasadna.org.il/gtfs_routes/list"

OPERATOR_NAMES = {
    3: "אגד", 4: "אגד תעבורה", 5: "דן", 7: "נסיעות ותיירות",
    14: "נתיב אקספרס", 15: "מטרופולין", 16: "סופרבוס",
    18: "קווים", 25: "אלקטרה אפיקים", 31: "דן בדרום", 32: "דן באר שבע",
}  # fmt: skip

CONGESTED_BELOW_KMH = 15
GTFS_BATCH_SIZE = 50
GTFS_LOOKBACK_DAYS = 7

# line_ref -> route details; kept for the life of the process (lines rarely change).
_ROUTE_CACHE: dict[int, dict] = {}


def cache_latest_routes(routes: list[dict[str, Any]]) -> None:
    """Caches the first (= newest, the API sorts by date desc) GTFS row of each line."""
    for route in routes:
        line_ref = route.get("line_ref")
        if line_ref is None or line_ref in _ROUTE_CACHE:
            continue
        _ROUTE_CACHE[line_ref] = {
            "line_number": route.get("route_short_name") or str(line_ref),
            "route_name": route.get("route_long_name") or "N/A",
            "agency_name": route.get("agency_name"),
        }


def lookup_route_details(session: requests.Session, line_refs: set[int]) -> dict[int, dict]:
    """line_ref -> {line_number, route_name, agency_name} from the latest GTFS route.

    Lines are looked up in batches (`line_refs` accepts a comma-separated list) over the
    last week of GTFS dates, instead of one request per line.
    """
    missing = sorted(line_refs - _ROUTE_CACHE.keys())
    log.info("Route details: %d lines, %d new to look up", len(line_refs), len(missing))
    date_from = (datetime.now(timezone.utc) - timedelta(days=GTFS_LOOKBACK_DAYS)).date()
    for start in range(0, len(missing), GTFS_BATCH_SIZE):
        chunk = missing[start : start + GTFS_BATCH_SIZE]
        try:
            resp = session.get(
                GTFS_ROUTES_URL,
                params={
                    "line_refs": ",".join(map(str, chunk)),
                    "date_from": date_from.isoformat(),
                    "order_by": "date desc",
                    # one row per line per GTFS date, plus headroom
                    "limit": len(chunk) * (GTFS_LOOKBACK_DAYS + 2),
                },
                timeout=60,
            )
            resp.raise_for_status()
            cache_latest_routes(resp.json())
        except (requests.RequestException, ValueError) as exc:
            log.warning("GTFS lookup failed for %d lines: %s", len(chunk), exc)
    return {ref: _ROUTE_CACHE[ref] for ref in line_refs if ref in _ROUTE_CACHE}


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
        # join key to GTFS plan / SIRI actual rides in the batch layer
        "line_ref": line_ref,
        # Official GTFS agency name first; the local dictionary is only a fallback.
        "operator_name": route_info.get("agency_name")
        or OPERATOR_NAMES.get(op_id, f"Operator_{op_id}"),
        "line_number": route_info["line_number"],
        "route_name": route_info["route_name"],
        "vehicle_id": str(bus.get("siri_ride__vehicle_ref") or bus.get("id")),
        "velocity_kmh": velocity or 0,
        "traffic_status": classify_speed(velocity),
        "location": {"lat": float(lat), "lon": float(lon)},
    }


def run_producer(limit: int = 150) -> int:
    """One pull -> Kafka. Returns the number of events the broker did not acknowledge."""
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
    return report.failed


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--interval",
        type=float,
        default=float(os.getenv("BUS_INTERVAL_SEC", "0")),
        help="seconds between pulls; 0 = pull once and exit (default)",
    )
    parser.add_argument(
        "--limit",
        type=int,
        default=int(os.getenv("BUS_LIMIT", "150")),
        help="max GPS pings per pull",
    )
    args = parser.parse_args()
    setup_logging()
    raise SystemExit(run_job(lambda: run_producer(args.limit), args.interval, log))


if __name__ == "__main__":
    main()
