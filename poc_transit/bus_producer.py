import json
from datetime import datetime, timedelta, timezone
import requests
from confluent_kafka import Producer

KAFKA_BOOTSTRAP = "localhost:9092"
TOPIC = "transit.buses"

SIRI_URL = "https://open-bus-stride-api.hasadna.org.il/siri_vehicle_locations/list"
GTFS_ROUTES_URL = "https://open-bus-stride-api.hasadna.org.il/gtfs_routes/list"

OPERATOR_NAMES = {
    3: "אגד", 4: "אגד תעבורה", 5: "דן", 7: "נסיעות ותיירות",
    14: "נתיב אקספרס", 15: "מטרופולין", 16: "סופרבוס",
    18: "קווים", 25: "אלקטרה אפיקים", 31: "דן בדרום", 32: "דן באר שבע",
}

def lookup_route_details(line_refs: set) -> dict:
    route_cache = {}
    print(f"Looking up route details for {len(line_refs)} unique lines...")
    for line_ref in line_refs:
        if not line_ref:
            continue
        try:
            resp = requests.get(
                GTFS_ROUTES_URL,
                params={"line_refs": line_ref, "order_by": "date desc", "limit": 1},
                timeout=8,
            )
            if resp.ok and resp.json():
                route = resp.json()[0]
                route_cache[line_ref] = {
                    "line_number": route.get("route_short_name", str(line_ref)),
                    "route_name": route.get("route_long_name", "N/A"),
                }
        except requests.RequestException:
            continue
    return route_cache

def classify_speed(velocity) -> str:
    if velocity is None or velocity == 0:
        return "STOPPED"
    if velocity < 15:
        return "CONGESTED"
    return "FLOWING"

def run_producer(limit: int = 150):
    producer = Producer({"bootstrap.servers": KAFKA_BOOTSTRAP})

    now_utc = datetime.now(timezone.utc)
    time_to = now_utc - timedelta(minutes=5)
    time_from = time_to - timedelta(minutes=15)

    resp = requests.get(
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
    print(f"Fetched {len(raw_buses)} GPS pings from OpenBus.")

    unique_lines = {b.get("siri_route__line_ref") for b in raw_buses if b.get("siri_route__line_ref")}
    route_lookup = lookup_route_details(unique_lines)

    sent = 0
    for bus in raw_buses:
        lat, lon = bus.get("lat"), bus.get("lon")
        if lat is None or lon is None:
            continue

        op_id = bus.get("siri_route__operator_ref")
        line_ref = bus.get("siri_route__line_ref")
        route_info = route_lookup.get(line_ref, {"line_number": str(line_ref), "route_name": "N/A"})
        vehicle_id = str(bus.get("siri_ride__vehicle_ref") or bus.get("id"))

        event = {
            "event_id": str(bus.get("id")),
            "timestamp": bus.get("recorded_at_time"),
            "operator_id": op_id,
            "operator_name": OPERATOR_NAMES.get(op_id, f"Operator_{op_id}"),
            "line_number": route_info["line_number"],
            "route_name": route_info["route_name"],
            "vehicle_id": vehicle_id,
            "velocity_kmh": bus.get("velocity") or 0,
            "traffic_status": classify_speed(bus.get("velocity")),
            "location": {"lat": float(lat), "lon": float(lon)},
        }

        producer.produce(
            topic=TOPIC,
            key=vehicle_id.encode("utf-8"),
            value=json.dumps(event, ensure_ascii=False).encode("utf-8"),
        )
        sent += 1

    producer.flush()
    print(f"[OK] Produced {sent} events to Kafka topic '{TOPIC}'.")

if __name__ == "__main__":
    run_producer()